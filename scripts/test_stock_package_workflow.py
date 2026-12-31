#!/usr/bin/env python3
"""A tripwire for review on the signing path of the package workflow.

The attest path of .github/workflows/stock-package.yml does not run on a pull
request, and neither do the two jobs that publish: release-draft, on the push
of a release tag, and image, on a manual run on such a tag with the input
push_image. Purpose: a change to the workflow's signing-related or publishing
jobs or top-level settings is meant to turn the majors job red until the
copies held in this file are changed in the same diff, which is where a
reviewer looks.

The rules are the code of problems() and of Loader below; this text does not
restate them. Read the code.

It is a tripwire for review, not a security boundary. The boundary is the
job's permissions and the event guard as GitHub enforces them. No test here
shows how GitHub reads or enforces a workflow. The loader is this test's own.

Known not to be covered, without claim of completeness:

- What is built: the jobs majors and quickstart-major, the upload of the
  artifact, and the scripts and files they run. A change to them changes
  what a later run signs without failing this test.
- A key of majors, quickstart-major or quickstart spelled in another case,
  or one GitHub does not know.
- The quickstart job's script and condition.
- The pull_request event's branches and paths, including the lines that
  make this test run when the workflow changes; the input's description; the
  workflow's name.
- How verify-artifacts names its actions and what it writes into its shell:
  its copy below has actions by tag and the major in its script.
- That the jobs work when run, that the commits named are the actions meant,
  or that a copy below is a good job.
- An action or a command that signs or verifies under a name or a spelling
  the code does not look for.
- A token handed over under a name the code does not look for: it looks for
  "token" in the env of a step and of the two publishing jobs, in the "with"
  of their actions, and for "secrets." anywhere.
- That the push refuses an existing tag, that the draft step checks the tag's
  commit, or anything else the scripts of the two publishing jobs do: only
  the copies hold those, and a copy changed with its job says nothing.
- A command that makes a release or pushes an image under a spelling the
  code does not look for (it looks for "gh release", "docker push" and
  "docker login" in a script), and what the scripts of release-draft and
  image do beyond what their copies below show.
- Whether the registry, the release or the tag behave as the jobs assume: no
  tag has been pushed and no image has been pushed from this workflow when
  this was written.
"""
import copy
import json
import os
import re
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOW = os.path.join(ROOT, ".github/workflows/stock-package.yml")

TAG = "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')"
TAGS = ["v[0-9]+.[0-9]+.[0-9]+", "v[0-9]+.[0-9]+.[0-9]+-rc.[0-9]+"]
SHAPE = "grep -Eqx 'v[0-9]+\\.[0-9]+\\.[0-9]+(-rc\\.[0-9]+)?'"
# the steps that may be given the token, with what they are given
TOKEN_STEPS = {("release-draft", "Create the draft release for the tag"): {"GH_TOKEN": "${{ github.token }}"},
               ("image", "Log in to the registry"): {"REGISTRY_TOKEN": "${{ github.token }}"}}
GUARD = "(github.event_name == 'workflow_dispatch' && inputs.attest == true) || (" + TAG + ")"
IMAGE_GUARD = ("github.event_name == 'workflow_dispatch' && inputs.push_image == true"
               " && startsWith(github.ref, 'refs/tags/v')")
GROUP = ("stock-package-${{ (github.event_name == 'push' || (github.event_name == 'workflow_dispatch'"
         " && (inputs.attest == true || inputs.push_image == true))) && github.run_id || github.ref }}")
TOP = {"name", "on", "concurrency", "permissions", "env", "jobs"}
ENV = {"COMPOSE_FILE": "src/backend/access/lakehouse/stock/docker/compose.yml"}

# The held copies of three jobs.
VERIFY_ARTIFACTS = {'name': 'verify-artifacts (pg${{ matrix.major }})',
 'needs': ['majors', 'quickstart-major'],
 'runs-on': 'ubuntu-24.04',
 'timeout-minutes': 20,
 'strategy': {'fail-fast': False, 'matrix': {'major': '${{ fromJSON(needs.majors.outputs.list) }}'}},
 'steps': [{'uses': 'actions/checkout@v4', 'with': {'persist-credentials': False}},
           {'name': 'Download the package files of this major',
            'uses': 'actions/download-artifact@v4',
            'with': {'name': 'stock-package-pg${{ matrix.major }}', 'path': '${{ runner.temp }}/package'}},
           {'name': 'The files are the ones the run kept, for this major, with their notices',
            'run': 'cd "$RUNNER_TEMP/package"\n'
                   'ls -l dist notices\n'
                   '[ "$(ls dist | grep -c .)" = 3 ] || { echo "FAIL: expected a tarball, a source archive and '
                   'SHA256SUMS" >&2; exit 1; }\n'
                   'ls dist/anvai-lake-fdw-*-pg${{ matrix.major }}-*.tar.gz dist/anvai-lake-fdw-*-source.zip '
                   'dist/SHA256SUMS >/dev/null\n'
                   '[ -s notices/lakehouse-third-party-notices.txt ] && [ -s '
                   'notices/lakehouse-rust-library-notices.html ] \\\n'
                   '    || { echo "FAIL: a notices file is missing or empty" >&2; exit 1; }\n'
                   '# SHA256SUMS names exactly the other two files, and both match\n'
                   'sed \'s/^[0-9a-f]\\{64\\}  //\' dist/SHA256SUMS | sort > "$RUNNER_TEMP/summed"\n'
                   'ls dist | grep -vx SHA256SUMS | sort > "$RUNNER_TEMP/present"\n'
                   'cmp "$RUNNER_TEMP/summed" "$RUNNER_TEMP/present" \\\n'
                   '    || { echo "FAIL: SHA256SUMS does not name exactly the tarball and the source archive" '
                   '>&2; exit 1; }\n'
                   '(cd dist && sha256sum -c --strict SHA256SUMS)\n'},
           {'name': 'The two notices files are the copies the tarball carries',
            'run': 'sh scripts/stock_package.sh notices "$RUNNER_TEMP"/package/dist/anvai-lake-fdw-*.tar.gz '
                   '"$RUNNER_TEMP/from-tarball"\n'
                   'for name in lakehouse-third-party-notices.txt lakehouse-rust-library-notices.html; do\n'
                   '    cmp "$RUNNER_TEMP/package/notices/$name" "$RUNNER_TEMP/from-tarball/$name" \\\n'
                   '        || { echo "FAIL: $name differs from the copy in the tarball" >&2; exit 1; }\n'
                   '    echo "$name: the kept copy equals the tarball\'s"\n'
                   'done\n'},
           {'name': 'Install the tarball on a plain PostgreSQL image of the same major',
            'run': 'sh scripts/stock_package.sh verify "$RUNNER_TEMP/package/dist"'}]}

ATTEST = {'name': 'attest (pg${{ matrix.major }})',
 'needs': ['majors', 'verify-artifacts'],
 'if': GUARD,
 'runs-on': 'ubuntu-24.04',
 'timeout-minutes': 10,
 'permissions': {'contents': 'read', 'id-token': 'write', 'attestations': 'write'},
 'strategy': {'fail-fast': False, 'matrix': {'major': '${{ fromJSON(needs.majors.outputs.list) }}'}},
 'env': {'MAJOR': '${{ matrix.major }}'},
 'steps': [{'name': 'Download the package files of this major',
            'uses': 'actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093',
            'with': {'name': 'stock-package-pg${{ matrix.major }}', 'path': '${{ runner.temp }}/package'}},
           {'name': 'The files are the three verify-artifacts checked',
            'run': 'cd "$RUNNER_TEMP/package/dist" || exit 1\n'
                   '[ "$(ls -A | grep -c .)" = 3 ] || { echo "FAIL: expected a tarball, a source archive and '
                   'SHA256SUMS" >&2; exit 1; }\n'
                   'ls anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz anvai-lake-fdw-*-source.zip SHA256SUMS >/dev/null '
                   '|| exit 1\n'
                   '# SHA256SUMS names exactly the other two files, and both match\n'
                   'sed \'s/^[0-9a-f]\\{64\\}  //\' SHA256SUMS | sort > "$RUNNER_TEMP/summed" || exit 1\n'
                   'ls -A | grep -vx SHA256SUMS | sort > "$RUNNER_TEMP/present" || exit 1\n'
                   'cmp "$RUNNER_TEMP/summed" "$RUNNER_TEMP/present" \\\n'
                   '    || { echo "FAIL: SHA256SUMS does not name exactly the tarball and the source archive" '
                   '>&2; exit 1; }\n'
                   'sha256sum -c --strict SHA256SUMS || exit 1\n'
                   'sha256sum ./*\n'},
           {'name': 'Attest the tarball, the source archive and SHA256SUMS',
            'uses': 'actions/attest@1e69f48acb82d1966a394da916b4c1698aa569d6',
            'with': {'subject-path': '${{ runner.temp }}/package/dist/anvai-lake-fdw-*-pg${{ matrix.major '
                                     '}}-*.tar.gz\n'
                                     '${{ runner.temp }}/package/dist/anvai-lake-fdw-*-source.zip\n'
                                     '${{ runner.temp }}/package/dist/SHA256SUMS\n'}}]}

VERIFY_ATTESTATIONS = {'name': 'verify-attestations (pg${{ matrix.major }})',
 'needs': ['majors', 'attest'],
 'if': GUARD,
 'runs-on': 'ubuntu-24.04',
 'timeout-minutes': 10,
 'permissions': {'contents': 'read', 'attestations': 'read'},
 'strategy': {'fail-fast': False, 'matrix': {'major': '${{ fromJSON(needs.majors.outputs.list) }}'}},
 'env': {'GH_TOKEN': '${{ github.token }}',
         'MAJOR': '${{ matrix.major }}',
         'IDENTITY': '${{ github.server_url }}/${{ github.repository '
                     '}}/.github/workflows/stock-package.yml@${{ github.ref }}',
         'OTHER_IDENTITY': '${{ github.server_url }}/${{ github.repository '
                           '}}/.github/workflows/datalake-ci.yml@${{ github.ref }}'},
 'steps': [{'name': 'Download the package files of this major',
            'uses': 'actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093',
            'with': {'name': 'stock-package-pg${{ matrix.major }}', 'path': '${{ runner.temp }}/package'}},
           {'name': 'Each file has an attestation from this workflow, ref and commit',
            'run': 'cd "$RUNNER_TEMP/package/dist" || exit 1\n'
                   '[ "$(ls -A | grep -c .)" = 3 ] || { echo "FAIL: expected three files" >&2; exit 1; }\n'
                   'for f in anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz anvai-lake-fdw-*-source.zip SHA256SUMS; do\n'
                   '    [ -f "$f" ] || { echo "FAIL: $f is missing" >&2; exit 1; }\n'
                   '    ok=no\n'
                   '    # the store may take a moment to serve what was just written\n'
                   '    for try in 1 2 3 4 5; do\n'
                   '        if gh attestation verify "$f" --repo "$GITHUB_REPOSITORY" \\\n'
                   '               --cert-identity "$IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '               --source-digest "$GITHUB_SHA" --deny-self-hosted-runners; then\n'
                   '            ok=yes; break\n'
                   '        fi\n'
                   '        sleep 15\n'
                   '    done\n'
                   '    [ "$ok" = yes ] || { echo "FAIL: no attestation verifies for $f" >&2; exit 1; }\n'
                   'done\n'},
           {'name': "The tarball's attestation, kept as a file, verifies the tarball",
            'run': 'mkdir "$RUNNER_TEMP/kept" || exit 1\n'
                   'cd "$RUNNER_TEMP/kept" || exit 1\n'
                   'set -- "$RUNNER_TEMP"/package/dist/anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz\n'
                   '{ [ "$#" = 1 ] && [ -f "$1" ]; } || { echo "FAIL: expected one tarball of this major" >&2; '
                   'exit 1; }\n'
                   'cp "$1" "$RUNNER_TEMP/tarball.tar.gz" || exit 1\n'
                   '# gh writes one file named after the digest into this directory, and\n'
                   '# reports success also when it found nothing to write; the store may\n'
                   '# take a moment to serve what was just written\n'
                   'got=no\n'
                   'for try in 1 2 3 4 5; do\n'
                   '    rm -f -- *.jsonl || exit 1\n'
                   '    if gh attestation download "$RUNNER_TEMP/tarball.tar.gz" --repo "$GITHUB_REPOSITORY" \\\n'
                   '           && [ "$(ls -A | grep -c .)" != 0 ]; then\n'
                   '        got=yes; break\n'
                   '    fi\n'
                   '    sleep 15\n'
                   'done\n'
                   '[ "$got" = yes ] || { echo "FAIL: the attestation could not be downloaded" >&2; exit 1; }\n'
                   '[ "$(ls -A | grep -c .)" = 1 ] || { echo "FAIL: expected one downloaded file" >&2; exit 1; '
                   '}\n'
                   'set -- *.jsonl\n'
                   '{ [ "$#" = 1 ] && [ -s "$1" ]; } || { echo "FAIL: no attestation was written" >&2; exit 1; '
                   '}\n'
                   'mv "$1" "$RUNNER_TEMP/attestation.jsonl" || exit 1\n'
                   'gh attestation verify "$RUNNER_TEMP/tarball.tar.gz" --repo "$GITHUB_REPOSITORY" \\\n'
                   '    --bundle "$RUNNER_TEMP/attestation.jsonl" \\\n'
                   '    --cert-identity "$IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '    --source-digest "$GITHUB_SHA" --deny-self-hosted-runners \\\n'
                   '    || { echo "FAIL: the tarball does not verify from the kept attestation" >&2; exit 1; '
                   '}\n'},
           {'name': 'Another workflow file as the signer is refused',
            'run': 'out=$(gh attestation verify "$RUNNER_TEMP/tarball.tar.gz" --repo "$GITHUB_REPOSITORY" \\\n'
                   '          --bundle "$RUNNER_TEMP/attestation.jsonl" \\\n'
                   '          --cert-identity "$OTHER_IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '          --source-digest "$GITHUB_SHA" --deny-self-hosted-runners 2>&1) \\\n'
                   '    && { echo "FAIL: the tarball verified with another workflow file as its signer" >&2; '
                   'exit 1; }\n'
                   'printf \'%s\\n\' "$out"\n'
                   'printf \'%s\\n\' "$out" | grep -q \'verifying with issuer\' \\\n'
                   '    || { echo "FAIL: refused, but not with gh\'s text for an attestation that does not '
                   'meet the signer and digest asked for" >&2; exit 1; }\n'
                   'echo "refused; gh\'s text is the one expected for an attestation that does not meet the '
                   'signer and digest asked for"\n'},
           {'name': 'Another commit is refused',
            'run': 'out=$(gh attestation verify "$RUNNER_TEMP/tarball.tar.gz" --repo "$GITHUB_REPOSITORY" \\\n'
                   '          --bundle "$RUNNER_TEMP/attestation.jsonl" \\\n'
                   '          --cert-identity "$IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '          --source-digest 0000000000000000000000000000000000000000 \\\n'
                   '          --deny-self-hosted-runners 2>&1) \\\n'
                   '    && { echo "FAIL: the tarball verified with another commit as its source" >&2; exit 1; '
                   '}\n'
                   'printf \'%s\\n\' "$out"\n'
                   'printf \'%s\\n\' "$out" | grep -q \'expected SourceRepositoryDigest to be\' \\\n'
                   '    || { echo "FAIL: refused, but not with gh\'s text for another commit" >&2; exit 1; }\n'
                   'echo "refused; gh\'s text is the one expected for another commit"\n'},
           {'name': 'Another ref is refused',
            'run': 'out=$(gh attestation verify "$RUNNER_TEMP/tarball.tar.gz" --repo "$GITHUB_REPOSITORY" \\\n'
                   '          --bundle "$RUNNER_TEMP/attestation.jsonl" \\\n'
                   '          --cert-identity "$IDENTITY" --source-ref refs/heads/no-such-ref-as-this \\\n'
                   '          --source-digest "$GITHUB_SHA" --deny-self-hosted-runners 2>&1) \\\n'
                   '    && { echo "FAIL: the tarball verified with another ref as its source" >&2; exit 1; }\n'
                   'printf \'%s\\n\' "$out"\n'
                   'printf \'%s\\n\' "$out" | grep -q \'expected SourceRepositoryRef to be\' \\\n'
                   '    || { echo "FAIL: refused, but not with gh\'s text for another ref" >&2; exit 1; }\n'
                   'echo "refused; gh\'s text is the one expected for another ref"\n'},
           {'name': 'A changed copy of the tarball is refused',
            'run': 'cp "$RUNNER_TEMP/tarball.tar.gz" "$RUNNER_TEMP/changed.tar.gz" || exit 1\n'
                   'printf x >> "$RUNNER_TEMP/changed.tar.gz" || exit 1\n'
                   'out=$(gh attestation verify "$RUNNER_TEMP/changed.tar.gz" --repo "$GITHUB_REPOSITORY" \\\n'
                   '          --bundle "$RUNNER_TEMP/attestation.jsonl" \\\n'
                   '          --cert-identity "$IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '          --source-digest "$GITHUB_SHA" --deny-self-hosted-runners 2>&1) \\\n'
                   '    && { echo "FAIL: a changed copy of the tarball verified" >&2; exit 1; }\n'
                   'printf \'%s\\n\' "$out"\n'
                   'printf \'%s\\n\' "$out" | grep -q \'verifying with issuer\' \\\n'
                   '    || { echo "FAIL: refused, but not with gh\'s text for an attestation that does not '
                   'meet the signer and digest asked for" >&2; exit 1; }\n'
                   'echo "refused; gh\'s text is the one expected for an attestation that does not meet the '
                   'signer and digest asked for"\n'}]}


# The held copies of the two jobs that publish.
RELEASE_DRAFT = {'needs': ['majors', 'verify-artifacts', 'verify-attestations'],
 'if': "github.event_name == 'push' && startsWith(github.ref, 'refs/tags/v')",
 'runs-on': 'ubuntu-24.04',
 'timeout-minutes': 10,
 'permissions': {'contents': 'write'},
 'env': {'MAJORS': '${{ needs.majors.outputs.list }}'},
 'steps': [{'name': 'Download the package files of every major',
            'uses': 'actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093',
            'with': {'pattern': 'stock-package-pg*', 'path': '${{ runner.temp }}/packages'}},
           {'name': 'Gather the release files',
            'run': 'printf \'%s\\n\' "$GITHUB_REF_NAME" | grep -Eqx \'v[0-9]+\\.[0-9]+\\.[0-9]+(-rc\\.[0-9]+)?\' \\\n'
                   '    || { echo "FAIL: the tag $GITHUB_REF_NAME is not v<n>.<n>.<n> or v<n>.<n>.<n>-rc.<n>" >&2; '
                   'exit 1; }\n'
                   'majors=$(printf \'%s\' "$MAJORS" | tr -d \'[] "\' | tr \',\' \' \') || exit 1\n'
                   '[ -n "$majors" ] || { echo "FAIL: no major is named" >&2; exit 1; }\n'
                   'cd "$RUNNER_TEMP/packages" || exit 1\n'
                   'for m in $majors; do echo "stock-package-pg$m"; done | sort > "$RUNNER_TEMP/expected" || exit 1\n'
                   'ls -A | sort > "$RUNNER_TEMP/present" || exit 1\n'
                   'cmp "$RUNNER_TEMP/expected" "$RUNNER_TEMP/present" \\\n'
                   '    || { echo "FAIL: the artifacts are not exactly one for each major" >&2; exit 1; }\n'
                   'mkdir "$RUNNER_TEMP/release" || exit 1\n'
                   'source="anvai-lake-fdw-$GITHUB_REF_NAME-source.zip"\n'
                   'for m in $majors; do\n'
                   '    d="stock-package-pg$m/dist"\n'
                   '    [ "$(ls -A "$d" | grep -c .)" = 3 ] \\\n'
                   '        || { echo "FAIL: pg$m: expected a tarball, a source archive and SHA256SUMS" >&2; exit 1; '
                   '}\n'
                   '    tarball=$(cd "$d" && ls anvai-lake-fdw-"$GITHUB_REF_NAME"-pg"$m"-*.tar.gz) \\\n'
                   '        || { echo "FAIL: pg$m: no tarball carries the tag and the major in its name" >&2; exit '
                   '1; }\n'
                   '    [ "$(printf \'%s\\n\' "$tarball" | grep -c .)" = 1 ] \\\n'
                   '        || { echo "FAIL: pg$m: more than one tarball" >&2; exit 1; }\n'
                   '    [ -f "$d/$source" ] || { echo "FAIL: pg$m: $source is missing" >&2; exit 1; }\n'
                   '    (cd "$d" && sha256sum -c --strict SHA256SUMS) || exit 1\n'
                   '    cp "$d/$tarball" "$RUNNER_TEMP/release/$tarball" || exit 1\n'
                   '    if [ -e "$RUNNER_TEMP/release/$source" ]; then\n'
                   '        cmp "$d/$source" "$RUNNER_TEMP/release/$source" \\\n'
                   '            || { echo "FAIL: pg$m: the source archive differs from another major\'s" >&2; exit '
                   '1; }\n'
                   '    else\n'
                   '        cp "$d/$source" "$RUNNER_TEMP/release/$source" || exit 1\n'
                   '    fi\n'
                   '    cp "$d/SHA256SUMS" "$RUNNER_TEMP/release/anvai-lake-fdw-$GITHUB_REF_NAME-pg$m.SHA256SUMS" || '
                   'exit 1\n'
                   'done\n'
                   '# each checksums file, under its new name, still fits the files beside it\n'
                   'cd "$RUNNER_TEMP/release" || exit 1\n'
                   'for sums in anvai-lake-fdw-*.SHA256SUMS; do\n'
                   '    sha256sum -c --strict "$sums" || exit 1\n'
                   'done\n'
                   'ls -l\n'
                   'sha256sum ./*\n'},
           {'name': 'Create the draft release for the tag',
            'env': {'GH_TOKEN': '${{ github.token }}'},
            'run': 'cd "$RUNNER_TEMP/release" || exit 1\n'
                   'at=$(gh api "repos/$GITHUB_REPOSITORY/commits/refs/tags/$GITHUB_REF_NAME" --jq .sha) \\\n'
                   '    || { echo "FAIL: the commit of the tag $GITHUB_REF_NAME could not be read" >&2; exit 1; }\n'
                   '[ "$at" = "$GITHUB_SHA" ] \\\n'
                   '    || { echo "FAIL: the tag $GITHUB_REF_NAME names $at now, and the files are of $GITHUB_SHA" '
                   '>&2; exit 1; }\n'
                   'if gh release view "$GITHUB_REF_NAME" --repo "$GITHUB_REPOSITORY" >/dev/null '
                   '2>"$RUNNER_TEMP/view.err"; then\n'
                   '    echo "FAIL: the tag $GITHUB_REF_NAME already has a release; delete it first if it is a stale '
                   'draft" >&2\n'
                   '    exit 1\n'
                   'fi\n'
                   'grep -qx \'release not found\' "$RUNNER_TEMP/view.err" \\\n'
                   '    || { echo "FAIL: no answer that the tag $GITHUB_REF_NAME has no release:" >&2\n'
                   '         cat "$RUNNER_TEMP/view.err" >&2; exit 1; }\n'
                   'expected="draft=true assets=$(ls -A | grep -c .)"\n'
                   '{\n'
                   '    echo "Draft made by the package workflow for the tag $GITHUB_REF_NAME, at commit '
                   '$GITHUB_SHA"\n'
                   '    echo "(run $GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID)."\n'
                   '    echo\n'
                   '    echo "Replace this text before publishing. The notes for operators are"\n'
                   '    echo "src/backend/access/lakehouse/RELEASE-NOTES.md at the tag; how to check a"\n'
                   '    echo "file is in src/backend/access/lakehouse/stock/README.md."\n'
                   '} > "$RUNNER_TEMP/notes.md" || exit 1\n'
                   'set -- --draft --verify-tag\n'
                   'case "$GITHUB_REF_NAME" in\n'
                   '    *-*) set -- "$@" --prerelease ;;\n'
                   'esac\n'
                   'gh release create "$GITHUB_REF_NAME" --repo "$GITHUB_REPOSITORY" "$@" \\\n'
                   '    --title "Anvai Lake $GITHUB_REF_NAME" --notes-file "$RUNNER_TEMP/notes.md" ./* \\\n'
                   '    || { echo "FAIL: the draft release could not be created" >&2; exit 1; }\n'
                   'made=$(gh release view "$GITHUB_REF_NAME" --repo "$GITHUB_REPOSITORY" --json isDraft,assets \\\n'
                   '    --jq \'"draft=\\(.isDraft) assets=\\(.assets | length)"\') || made="not read"\n'
                   'echo "$made"\n'
                   '[ "$made" = "$expected" ] \\\n'
                   '    || { echo "FAIL: expected $expected; a draft may exist, look before running this job again" '
                   '>&2; exit 1; }\n'}]}

IMAGE = {'name': 'image (pg${{ matrix.major }})',
 'needs': ['majors', 'verify-artifacts'],
 'if': "github.event_name == 'workflow_dispatch' && inputs.push_image == true && startsWith(github.ref, "
       "'refs/tags/v')",
 'runs-on': 'ubuntu-24.04',
 'timeout-minutes': 60,
 'permissions': {'contents': 'read', 'packages': 'write'},
 'strategy': {'fail-fast': False, 'matrix': {'major': '${{ fromJSON(needs.majors.outputs.list) }}'}},
 'concurrency': {'group': 'stock-package-image-${{ github.ref }}-pg${{ matrix.major }}', 'cancel-in-progress': False},
 'env': {'MAJOR': '${{ matrix.major }}', 'IMAGE': 'ghcr.io/anvai-labs/anvai-lake'},
 'steps': [{'name': 'Check out the tag',
            'uses': 'actions/checkout@08eba0b27e820071cde6df949e0beb9ba4906955',
            'with': {'persist-credentials': False}},
           {'name': 'Build the image of this major',
            'run': 'printf \'%s\\n\' "$GITHUB_REF_NAME" | grep -Eqx \'v[0-9]+\\.[0-9]+\\.[0-9]+(-rc\\.[0-9]+)?\' \\\n'
                   '    || { echo "FAIL: the tag $GITHUB_REF_NAME is not v<n>.<n>.<n> or v<n>.<n>.<n>-rc.<n>" >&2; '
                   'exit 1; }\n'
                   'selected=$(sh scripts/stock_package.sh compose-env "$MAJOR") || exit 1\n'
                   'base=$(printf \'%s\\n\' "$selected" | sed -n \'s/^PG_IMAGE=//p\') || exit 1\n'
                   '[ -n "$base" ] || { echo "FAIL: no base image for PostgreSQL $MAJOR" >&2; exit 1; }\n'
                   'name="$IMAGE:${GITHUB_REF_NAME#v}-pg$MAJOR"\n'
                   'docker build -f src/backend/access/lakehouse/stock/docker/Dockerfile \\\n'
                   '    --build-arg "PG_IMAGE=$base" -t "$name" . || exit 1\n'
                   'built=$(docker run --rm --entrypoint sh "$name" -c \'echo "$PG_MAJOR"\') || exit 1\n'
                   '[ "$built" = "$MAJOR" ] || { echo "FAIL: the image is PostgreSQL \'$built\', expected $MAJOR" '
                   '>&2; exit 1; }\n'
                   'echo "$name" > "$RUNNER_TEMP/image-name" || exit 1\n'},
           {'name': 'Log in to the registry',
            'env': {'REGISTRY_TOKEN': '${{ github.token }}'},
            'run': 'printf \'%s\' "$REGISTRY_TOKEN" | docker login ghcr.io -u "$GITHUB_ACTOR" --password-stdin || '
                   'exit 1\n'},
           {'name': 'Push the one tag, only if the registry says it is absent',
            'run': 'name=$(cat "$RUNNER_TEMP/image-name") || exit 1\n'
                   'if docker manifest inspect "$name" >/dev/null 2>"$RUNNER_TEMP/inspect.err"; then\n'
                   '    echo "FAIL: $name is already in the registry" >&2; exit 1\n'
                   'fi\n'
                   'grep -Eqi \'manifest unknown|name unknown|no such manifest\' "$RUNNER_TEMP/inspect.err" \\\n'
                   '    || { echo "FAIL: the registry did not answer that $name is absent:" >&2\n'
                   '         cat "$RUNNER_TEMP/inspect.err" >&2; exit 1; }\n'
                   'docker push "$name" || exit 1\n'
                   '# the image is pushed: nothing after this line fails the job\n'
                   'docker image inspect --format \'{{index .RepoDigests 0}}\' "$name" || echo "no digest to show '
                   'for $name"\n'
                   'docker logout ghcr.io || echo "the logout failed"\n'}]}

SIGNING = ("attest", "verify-attestations")
PUBLISHING = ("release-draft", "image")
HELD = {"verify-artifacts": VERIFY_ARTIFACTS, "attest": ATTEST, "verify-attestations": VERIFY_ATTESTATIONS,
        "release-draft": RELEASE_DRAFT, "image": IMAGE}
JOBS = {"majors", "quickstart-major", "quickstart"} | set(HELD)


BOOL = re.compile(r"(?:true|True|TRUE|false|False|FALSE)\Z")
INT = re.compile(r"[-+]?(?:0|[1-9][0-9]*)\Z")
FLOAT = re.compile(r"(?:[-+]?(?:[0-9]+\.[0-9]*|\.[0-9]+)(?:[eE][-+]?[0-9]+)?|[-+]?[0-9]+[eE][-+]?[0-9]+)\Z")
USES = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}\Z")


class Loader(yaml.SafeLoader):
    """This test's own reading of YAML. It is not GitHub's reader."""

    def compose_scalar_node(self, anchor):
        event = self.peek_event()
        if event.tag == "!" or (event.tag is not None and event.style is not None):
            raise yaml.composer.ComposerError(
                None, None, "a tag on a scalar that is not plain, or the tag '!', is not read by this test",
                event.start_mark)
        return super().compose_scalar_node(anchor)

    def construct_mapping(self, node, deep=False):
        seen = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=True)
            if key in seen:
                raise yaml.constructor.ConstructorError(
                    None, None, "the key %r occurs twice in one mapping" % (key,), key_node.start_mark)
            seen.add(key)
        return super().construct_mapping(node, deep)

    def strict(self, node, pattern, kind, make):
        value = self.construct_scalar(node)
        if not pattern.fullmatch(value):
            raise yaml.constructor.ConstructorError(
                None, None, "%r is not %s as this test reads one" % (value, kind), node.start_mark)
        return make(value)

    def strict_bool(self, node):
        return self.strict(node, BOOL, "a boolean", lambda v: v.lower() == "true")

    def strict_int(self, node):
        return self.strict(node, INT, "an integer", int)

    def strict_float(self, node):
        return self.strict(node, FLOAT, "a float", float)


Loader.yaml_implicit_resolvers = {
    first: [(tag, regexp) for tag, regexp in resolvers
            if tag.rsplit(":", 1)[1] not in ("bool", "int", "float", "timestamp")]
    for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()}
Loader.add_implicit_resolver("tag:yaml.org,2002:bool", BOOL, list("tTfF"))
Loader.add_implicit_resolver("tag:yaml.org,2002:int", INT, list("-+0123456789"))
Loader.add_implicit_resolver("tag:yaml.org,2002:float", FLOAT, list("-+0123456789."))
Loader.add_constructor("tag:yaml.org,2002:bool", Loader.strict_bool)
Loader.add_constructor("tag:yaml.org,2002:int", Loader.strict_int)
Loader.add_constructor("tag:yaml.org,2002:float", Loader.strict_float)


def typed(value):
    if isinstance(value, dict):
        return "{" + ",".join(sorted(typed(k) + ":" + typed(v) for k, v in value.items())) + "}"
    if isinstance(value, list):
        return "[" + ",".join(typed(v) for v in value) + "]"
    return type(value).__name__ + " " + json.dumps(value)


def same(a, b):
    return typed(a) == typed(b)


def text():
    with open(WORKFLOW, encoding="utf-8") as f:
        return f.read()


def load(source=None):
    return yaml.load(text() if source is None else source, Loader=Loader)


def needs(job):
    n = job.get("needs", [])
    return [n] if isinstance(n, str) else n


def problems(doc):
    out = []
    if not isinstance(doc, dict) or set(doc) != TOP:
        out.append("the workflow's top-level keys differ from name, on, concurrency, permissions, env, jobs")
        return out
    if not same(doc["env"], ENV):
        out.append("the workflow's own env differs from the one written in this test")
    events = doc["on"]
    if not isinstance(events, dict) or set(events) != {"pull_request", "workflow_dispatch", "push"}:
        out.append("the workflow starts on something other than pull_request, workflow_dispatch and push")
        return out
    if not same(events["push"], {"tags": TAGS}):
        out.append("a push starts the workflow for something other than the two shapes of a release tag")
    dispatch = events["workflow_dispatch"] or {}
    inputs = dispatch.get("inputs") or {}
    if set(dispatch) != {"inputs"} or set(inputs) != {"attest", "push_image"}:
        out.append("workflow_dispatch has something other than the two inputs attest and push_image")
        return out
    for name in ("attest", "push_image"):
        one = inputs.get(name) or {}
        if not isinstance(one, dict) or set(one) != {"description", "type", "default"}:
            out.append("the input %s has keys other than description, type, default" % name)
            return out
        if not same(one["type"], "boolean") or not same(one["default"], False):
            out.append("the input %s is not a boolean whose default is the boolean false" % name)
    if not same(doc["permissions"], {"contents": "read"}):
        out.append("the workflow's own permissions differ from contents: read")
    if not same(doc["concurrency"], {"group": GROUP, "cancel-in-progress": True}):
        out.append("the concurrency setting is not the one that keeps a signing or publishing run apart")

    jobs = doc["jobs"]
    if not isinstance(jobs, dict) or set(jobs) != JOBS:
        out.append("the job names differ from majors, quickstart-major, verify-artifacts, quickstart, "
                   "attest, verify-attestations, release-draft, image")
    if out:
        return out

    for name, held in HELD.items():
        if not same(jobs[name], held):
            out.append("the job %s differs from the copy this test holds" % name)

    guards = {"attest": GUARD, "verify-attestations": GUARD, "release-draft": TAG, "image": IMAGE_GUARD}
    for name in SIGNING + PUBLISHING:
        job = jobs[name]
        if not same(job.get("if"), guards[name]):
            out.append("%s is not limited to the runs this test names for it" % name)
        for step in job.get("steps", []):
            if "uses" in step and not USES.fullmatch(str(step["uses"])):
                out.append("%s names an action otherwise than by commit" % name)
            if "${{" in str(step.get("run", "")):
                out.append("%s writes an expression into a shell" % name)
            allowed = {"name", "uses", "with", "run"}
            given = TOKEN_STEPS.get((name, step.get("name")))
            if given is not None:
                allowed = allowed | {"env"}
                if not same(step.get("env"), given):
                    out.append("the step of %s that gets the token is given something else" % name)
            if set(step) - allowed:
                out.append("a step of %s has a key other than name, uses, with, run" % name)
        keys = {"name", "needs", "if", "runs-on", "timeout-minutes", "permissions", "strategy", "env", "steps"}
        if set(job) - (keys | ({"concurrency"} if name == "image" else set())):
            out.append("%s has a key this test does not know" % name)
        if not same(job.get("runs-on"), "ubuntu-24.04"):
            out.append("%s does not run on the hosted runner named" % name)
    if not same(jobs["attest"].get("permissions"), {"contents": "read", "id-token": "write", "attestations": "write"}):
        out.append("attest's permissions differ from contents: read, id-token: write, attestations: write")
    if not same(jobs["verify-attestations"].get("permissions"), {"contents": "read", "attestations": "read"}):
        out.append("verify-attestations' permissions differ from contents: read, attestations: read")
    if not same(jobs["release-draft"].get("permissions"), {"contents": "write"}):
        out.append("release-draft's permissions differ from contents: write")
    if not same(jobs["image"].get("permissions"), {"contents": "read", "packages": "write"}):
        out.append("image's permissions differ from contents: read, packages: write")
    if not same(needs(jobs["release-draft"]), ["majors", "verify-artifacts", "verify-attestations"]):
        out.append("release-draft does not wait for majors, verify-artifacts and verify-attestations")
    if not same(needs(jobs["image"]), ["majors", "verify-artifacts"]):
        out.append("image does not wait for majors and verify-artifacts")
    token = [(n, str(s.get("name"))) for n, j in jobs.items() for s in j.get("steps", [])
             if "token" in str(s.get("env", "")).lower()]
    if sorted(token) != sorted(TOKEN_STEPS):
        out.append("the token is given to steps other than the one that creates the draft and the one that logs in")
    for name in PUBLISHING:
        if "token" in str(jobs[name].get("env", "")).lower() or "secrets" in str(jobs[name].get("env", "")):
            out.append("the token is given to every step of the job %s" % name)
        for one in jobs[name].get("steps", []):
            if "uses" in one and "token" in str(one.get("with", "")).lower():
                out.append("an action of the job %s is given a token" % name)
            if SHAPE not in str(one.get("run", "")) and one.get("name") in (
                    "Gather the release files", "Build the image of this major"):
                out.append("the job %s does not check the shape of the tag" % name)
    if "secrets." in str(doc):
        out.append("the workflow names a secret")
    checkout = [s for s in jobs["image"].get("steps", []) if str(s.get("uses", "")).startswith("actions/checkout@")]
    if len(checkout) != 1 or not same(checkout[0].get("with"), {"persist-credentials": False}):
        out.append("the image job's checkout is not the one that keeps no credentials")
    if not same(jobs["image"].get("concurrency"), {
            "group": "stock-package-image-${{ github.ref }}-pg${{ matrix.major }}", "cancel-in-progress": False}):
        out.append("two image runs for one tag and major do not wait for each other")

    for name, job in jobs.items():
        if name in SIGNING:
            continue
        for step in job.get("steps", []):
            run = str(step.get("run", ""))
            if name != "release-draft" and ("gh release" in run or "contents: write" in run):
                out.append("a script of the job %s holds the text gh release" % name)
            if name != "image" and ("docker push" in run or "docker login" in run):
                out.append("a script of the job %s pushes or logs in to a registry" % name)
        if name in PUBLISHING:
            continue
        if "permissions" in job:
            out.append("the job %s sets permissions of its own" % name)
        for step in job.get("steps", []):
            if "attest" in str(step.get("uses", "")).lower():
                out.append("a step of the job %s names an action with attest in its name" % name)
            if "gh attestation" in str(step.get("run", "")):
                out.append("a script of the job %s holds the text gh attestation" % name)

    checked = jobs["verify-artifacts"]
    if set(checked) - {"name", "needs", "runs-on", "timeout-minutes", "strategy", "steps"} or any(
            set(s) - {"name", "uses", "with", "run"} for s in checked.get("steps", [])):
        out.append("verify-artifacts, or a step of it, has a key other than the ones it has today")
    if not same(needs(checked), ["majors", "quickstart-major"]):
        out.append("verify-artifacts does not wait for majors and quickstart-major")
    if not any("sha256sum -c --strict SHA256SUMS" in str(s.get("run", "")) for s in checked.get("steps", [])):
        out.append("verify-artifacts does not name the checksum command")

    if not same(needs(jobs["quickstart"]), ["majors", "quickstart-major", "verify-artifacts"]):
        out.append("the quickstart check waits for something other than majors, quickstart-major, verify-artifacts")
    return out


def problems_of(source):
    try:
        return problems(load(source))
    except (yaml.YAMLError, ValueError, TypeError, AttributeError, RecursionError) as e:
        return ["the workflow is not read: %s: %s" % (type(e).__name__, " ".join(str(e).split()))]


def broken(change):
    doc = copy.deepcopy(load())
    change(doc)
    return problems(doc)


def step(doc, job, text):
    """The one step of a job whose name, action or script holds the text."""
    found = [s for s in doc["jobs"][job]["steps"]
             if text in s.get("name", "") or text in s.get("uses", "") or text in s.get("run", "")]
    assert len(found) == 1, (job, text, len(found))
    return found[0]


def rerun(doc, job, text, old, new):
    s = step(doc, job, text)
    assert old in s["run"], (job, text, old)
    s["run"] = s["run"].replace(old, new)


def attest_default(source, new):
    """The source with the attest input's default line replaced."""
    old = "        default: false\n      push_image:\n"
    assert source.count(old) == 1, old
    return source.replace(old, new + "      push_image:\n")


def swap(source, old, new):
    assert source.count(old) == 1, old
    return source.replace(old, new)


class Workflow(unittest.TestCase):
    def test_the_committed_workflow_has_no_problem(self):
        self.assertEqual(problems(load()), [])
        self.assertEqual(problems_of(text()), [])

    def test_the_copies_meet_the_rules_on_their_own(self):
        # a workflow whose five jobs are the copies themselves has no problem
        doc = load()
        for name, held in HELD.items():
            doc["jobs"][name] = copy.deepcopy(held)
        self.assertEqual(problems(doc), [])

    def test_each_breakage_is_named(self):
        A, V, C = "attest", "verify-attestations", "verify-artifacts"
        sign = "actions/attest@"
        sums = "sha256sum -c --strict"
        kept = "kept as a file"
        cases = {
            # what starts it, and with what
            "every tag starts it": lambda d: d["on"].update(push={"tags": ["*"]}),
            "every tag v* starts it": lambda d: d["on"].update(push={"tags": ["v*"]}),
            "a source checkpoint's tag starts it": lambda d: d["on"]["push"]["tags"].append("v[0-9]+.[0-9]+.[0-9]+-*"),
            "a branch push starts it": lambda d: d["on"].update(push={"branches": ["lakehouse-dev"]}),
            "a tag and a branch start it": lambda d: d["on"]["push"].update(branches=["main"]),
            "no tag starts it": lambda d: d["on"].pop("push"),
            "a release starts it": lambda d: d["on"].update(release={"types": ["published"]}),
            "push_image defaults to true": lambda d: d["on"]["workflow_dispatch"]["inputs"]["push_image"].update(
                default=True),
            "push_image is a string": lambda d: d["on"]["workflow_dispatch"]["inputs"]["push_image"].update(
                type="string"),
            "no push_image": lambda d: d["on"]["workflow_dispatch"]["inputs"].pop("push_image"),
            # the draft release
            "a draft on a manual run": lambda d: d["jobs"]["release-draft"].update({"if": GUARD}),
            "a draft on every run": lambda d: d["jobs"]["release-draft"].pop("if"),
            "a draft on always()": lambda d: d["jobs"]["release-draft"].update({"if": "always() && " + TAG}),
            "a draft before the signatures are checked": lambda d: d["jobs"]["release-draft"].update(
                needs=["majors", "verify-artifacts"]),
            "the draft job may write packages": lambda d: d["jobs"]["release-draft"]["permissions"].update(
                packages="write"),
            "the draft job may sign": lambda d: d["jobs"]["release-draft"]["permissions"].update(
                {"id-token": "write"}),
            "the release is not a draft": lambda d: rerun(
                d, "release-draft", "gh release create", "set -- --draft --verify-tag", "set -- --verify-tag"),
            "the release may make its tag": lambda d: rerun(
                d, "release-draft", "gh release create", "set -- --draft --verify-tag", "set -- --draft"),
            "the checksums are not checked again": lambda d: rerun(
                d, "release-draft", "Gather", "(cd \"$d\" && sha256sum -c --strict SHA256SUMS) || exit 1", "true"),
            "the source archives may differ": lambda d: rerun(d, "release-draft", "Gather", "cmp \"$d/$source\"", "true \"$d/$source\""),
            "the draft job checks out": lambda d: d["jobs"]["release-draft"]["steps"].insert(
                0, {"uses": "actions/checkout@" + "2" * 40}),
            "the draft's download by tag": lambda d: step(d, "release-draft", "actions/download-artifact@").update(
                uses="actions/download-artifact@v4"),
            "an expression in the draft's shell": lambda d: rerun(
                d, "release-draft", "gh release create", '"$GITHUB_REF_NAME" --repo', "${{ github.ref_name }} --repo"),
            "the draft job on a self-hosted runner": lambda d: d["jobs"]["release-draft"].update(
                {"runs-on": "self-hosted"}),
            "the draft job may fail quietly": lambda d: d["jobs"]["release-draft"].update({"continue-on-error": True}),
            "another job makes a release": lambda d: d["jobs"]["quickstart"]["steps"].append(
                {"run": "gh release create v1 --repo x"}),
            # the image
            "an image without the input": lambda d: d["jobs"]["image"].update(
                {"if": "github.event_name == 'workflow_dispatch' && startsWith(github.ref, 'refs/tags/v')"}),
            "an image on any ref": lambda d: d["jobs"]["image"].update(
                {"if": "github.event_name == 'workflow_dispatch' && inputs.push_image == true"}),
            "an image on a tag's push": lambda d: d["jobs"]["image"].update({"if": TAG}),
            "an image on every run": lambda d: d["jobs"]["image"].pop("if"),
            "an image before the package is verified": lambda d: d["jobs"]["image"].update(needs=["majors"]),
            "the image job may write contents": lambda d: d["jobs"]["image"]["permissions"].update(contents="write"),
            "the image job may sign": lambda d: d["jobs"]["image"]["permissions"].update({"id-token": "write"}),
            "the image's checkout by tag": lambda d: step(d, "image", "actions/checkout@").update(
                uses="actions/checkout@v4"),
            "the token for the whole image job": lambda d: d["jobs"]["image"]["env"].update(
                REGISTRY_TOKEN="${{ github.token }}"),
            "the token for the build step": lambda d: step(d, "image", "docker build").update(
                env={"REGISTRY_TOKEN": "${{ github.token }}"}),
            "an existing tag is overwritten": lambda d: rerun(
                d, "image", "docker push", 'if docker manifest inspect "$name" >/dev/null 2>"$RUNNER_TEMP/inspect.err"; then',
                "if false; then"),
            "a second tag is pushed": lambda d: rerun(
                d, "image", "docker push", 'docker push "$name" || exit 1',
                'docker push "$name" || exit 1\ndocker tag "$name" "$IMAGE:latest"\ndocker push "$IMAGE:latest"'),
            "another registry": lambda d: d["jobs"]["image"]["env"].update(IMAGE="docker.io/someone/x"),
            "an expression in the image's shell": lambda d: rerun(
                d, "image", "docker build", '"$MAJOR"', "${{ matrix.major }}"),
            "the image job on a self-hosted runner": lambda d: d["jobs"]["image"].update({"runs-on": "self-hosted"}),
            "the token by its secret's name": lambda d: d["jobs"]["image"]["env"].update(
                X="${{ secrets.GITHUB_TOKEN }}"),
            "a second step holds the text docker login": lambda d: d["jobs"]["image"]["steps"][1].update(
                run="# docker login\n" + d["jobs"]["image"]["steps"][1]["run"],
                env={"REGISTRY_TOKEN": "${{ github.token }}"}),
            "the login step is given more": lambda d: d["jobs"]["image"]["steps"][2]["env"].update(X="1"),
            "the image's checkout keeps credentials": lambda d: d["jobs"]["image"]["steps"][0]["with"].update(
                {"persist-credentials": True}),
            "the image's checkout is given a token": lambda d: d["jobs"]["image"]["steps"][0]["with"].update(
                token="${{ github.token }}"),
            "the token for the whole draft job": lambda d: d["jobs"]["release-draft"]["env"].update(
                GH_TOKEN="${{ github.token }}"),
            "the token for the gathering step": lambda d: d["jobs"]["release-draft"]["steps"][1].update(
                env={"GH_TOKEN": "${{ github.token }}"}),
            "the token for a step without a name": lambda d: d["jobs"]["release-draft"]["steps"].append(
                {"run": "true", "env": {"GH_TOKEN": "${{ github.token }}"}}),
            "the draft's download is given a token": lambda d: d["jobs"]["release-draft"]["steps"][0]["with"].update(
                {"github-token": "${{ github.token }}"}),
            "the draft job takes any tag": lambda d: rerun(d, "release-draft", "Gather", "grep -Eqx", "grep -Eq"),
            "the image job takes any tag": lambda d: rerun(d, "image", "docker build", "(-rc\\.[0-9]+)?", "(-.*)?"),
            "two image runs for one tag at once": lambda d: d["jobs"]["image"].pop("concurrency"),
            "a newer image run cancels an older one": lambda d: d["jobs"]["image"]["concurrency"].update(
                {"cancel-in-progress": True}),
            "the build job pushes": lambda d: d["jobs"]["quickstart-major"]["steps"].append(
                {"run": "docker push ghcr.io/anvai-labs/anvai-lake:x"}),
            "a publishing run shares the ref's group": lambda d: d["concurrency"].update(
                group=GROUP.replace(" || inputs.push_image == true", "")),
            "a tag's run shares the ref's group": lambda d: d["concurrency"].update(
                group=GROUP.replace("github.event_name == 'push' || ", "")),
            "pull_request_target starts it": lambda d: d["on"].update(pull_request_target={}),
            "the input defaults to true": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(default=True),
            "the input defaults to a word": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(default="off"),
            "the input is a string": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(type="string"),
            "a second input": lambda d: d["on"]["workflow_dispatch"]["inputs"].update(ref={"type": "string"}),
            "the workflow may write": lambda d: d["permissions"].update({"id-token": "write"}),
            "a signing run shares the ref's group": lambda d: d["concurrency"].update(
                group="stock-package-${{ github.ref }}"),
            "runs are never cancelled": lambda d: d["concurrency"].update({"cancel-in-progress": False}),
            # the top level
            "a shell for every job": lambda d: d.update(defaults={"run": {"shell": "true {0}"}}),
            "NODE_OPTIONS for every job": lambda d: d["env"].update(NODE_OPTIONS="--require=/tmp/x.js"),
            "BASH_ENV for every job": lambda d: d["env"].update(BASH_ENV="/tmp/x"),
            "GH_HOST for every job": lambda d: d["env"].update(GH_HOST="example.com"),
            "another compose file": lambda d: d["env"].update(COMPOSE_FILE="x.yml"),
            "no env": lambda d: d.pop("env"),
            "a run-name": lambda d: d.update({"run-name": "x"}),
            # other jobs
            "the build job may sign": lambda d: d["jobs"]["quickstart-major"].update(
                permissions={"id-token": "write", "attestations": "write"}),
            "the build job signs": lambda d: d["jobs"]["quickstart-major"]["steps"].append(
                {"uses": "actions/attest@v4"}),
            "the build job verifies": lambda d: d["jobs"]["quickstart-major"]["steps"].append(
                {"run": "gh attestation verify x --repo y"}),
            "a third job with permissions": lambda d: d["jobs"].update(
                extra={"runs-on": "ubuntu-24.04", "permissions": {"id-token": "write"}, "steps": [{"run": "true"}]}),
            "quickstart waits for attest": lambda d: d["jobs"]["quickstart"]["needs"].append("attest"),
            "a seventh job that uploads the artifact again": lambda d: d["jobs"].update(extra={
                "needs": ["verify-artifacts"], "runs-on": "ubuntu-24.04",
                "steps": [{"uses": "actions/upload-artifact@v4",
                           "with": {"name": "stock-package-pg19", "path": "x", "overwrite": True}}]}),
            "a job is gone": lambda d: d["jobs"].pop("quickstart"),
            "the input is required": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(required=True),
            "a second default in another case": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(
                Default=True),
            "the input has no description": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].pop("description"),
            "the default is the number 0": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(default=0),
            "attest's timeout is a float": lambda d: d["jobs"]["attest"].update({"timeout-minutes": 10.0}),
            "attest's fail-fast is the number 0": lambda d: d["jobs"]["attest"]["strategy"].update({"fail-fast": 0}),
            "cancel-in-progress is the number 1": lambda d: d["concurrency"].update({"cancel-in-progress": 1}),
            "the build job signs, the action in capitals": lambda d: d["jobs"]["quickstart-major"]["steps"].append(
                {"uses": "actions/Attest@1e69f48acb82d1966a394da916b4c1698aa569d6"}),
            "a failed try's file is left for the next": lambda d: rerun(
                d, "verify-attestations", "kept as a file", "    rm -f -- *.jsonl || exit 1\n", ""),
            "the kept attestation is asked for once": lambda d: rerun(
                d, "verify-attestations", "kept as a file", "for try in 1 2 3 4 5; do", "for try in 1; do"),
            # verify-artifacts, which the signature waits for
            "verify-artifacts may fail quietly": lambda d: d["jobs"][C].update({"continue-on-error": True}),
            "a verify-artifacts step may fail quietly": lambda d: step(d, C, sums).update({"continue-on-error": True}),
            "a verify-artifacts step is skipped": lambda d: step(d, C, sums).update({"if": False}),
            "verify-artifacts without its checksums": lambda d: step(d, C, sums).update(run="ls"),
            "verify-artifacts beside the build": lambda d: d["jobs"][C].update(needs=["majors"]),
            "its checksums may fail": lambda d: rerun(d, C, sums, "SHA256SUMS)", "SHA256SUMS) || true"),
            "its checking step leaves at once": lambda d: step(d, C, sums).update(
                run="exit 0\n" + step(d, C, sums)["run"]),
            "its checksum command is a comment": lambda d: step(d, C, sums).update(
                run="# sha256sum -c --strict SHA256SUMS\nls\n"),
            "its checking step goes on after a failure": lambda d: step(d, C, sums).update(
                run="set +e\n" + step(d, C, sums)["run"]),
            "its shell runs nothing": lambda d: d["jobs"][C].update(defaults={"run": {"shell": "true {0}"}}),
            "its checking step's shell runs nothing": lambda d: step(d, C, sums).update(shell="true {0}"),
            "it checks one major": lambda d: d["jobs"][C]["strategy"]["matrix"].update(major=[19]),
            "it does not install the tarball": lambda d: d["jobs"][C]["steps"].remove(
                step(d, C, "stock_package.sh verify")),
            "it only checks the sums": lambda d: d["jobs"][C].update(steps=[step(d, C, sums)]),
            "it downloads another artifact": lambda d: step(d, C, "actions/download-artifact@")["with"].update(
                name="another"),
            "it does not compare the notices": lambda d: d["jobs"][C]["steps"].remove(
                step(d, C, "from-tarball")),
            # the guard and the permissions
            "attest by input alone": lambda d: d["jobs"][A].update({"if": "inputs.attest == true"}),
            "attest on any push": lambda d: d["jobs"][A].update(
                {"if": GUARD.replace(" && startsWith(github.ref, 'refs/tags/v')", "")}),
            "attest on the image input": lambda d: d["jobs"][A].update(
                {"if": GUARD.replace("inputs.attest", "inputs.push_image")}),
            "attest by event alone": lambda d: d["jobs"][A].update({"if": "github.event_name == 'workflow_dispatch'"}),
            "attest has no condition": lambda d: d["jobs"][A].pop("if"),
            "attest on always()": lambda d: d["jobs"][A].update({"if": "always() && " + GUARD}),
            "verify has no condition": lambda d: d["jobs"][V].pop("if"),
            "attest may write contents": lambda d: d["jobs"][A]["permissions"].update(contents="write"),
            "attest may write packages": lambda d: d["jobs"][A]["permissions"].update(packages="write"),
            "verify may sign": lambda d: d["jobs"][V]["permissions"].update({"id-token": "write"}),
            # the shape of the jobs
            "attest before verify-artifacts": lambda d: d["jobs"][A].update(needs=["majors"]),
            "verify beside attest": lambda d: d["jobs"][V].update(needs=["majors"]),
            "attest for one major": lambda d: d["jobs"][A]["strategy"]["matrix"].update(major=[19]),
            "verify for one major": lambda d: d["jobs"][V]["strategy"]["matrix"].update(major=[19]),
            "attest may fail quietly": lambda d: d["jobs"][A].update({"continue-on-error": True}),
            "attest on a self-hosted runner": lambda d: d["jobs"][A].update({"runs-on": "self-hosted"}),
            "attest in a container": lambda d: d["jobs"][A].update(container="ubuntu:24.04"),
            "attest with a service": lambda d: d["jobs"][A].update(services={"x": {"image": "x"}}),
            "verify on a self-hosted runner": lambda d: d["jobs"][V].update({"runs-on": "self-hosted"}),
            # the steps of attest
            "signing before the checksums": lambda d: d["jobs"][A]["steps"].insert(1, d["jobs"][A]["steps"].pop(2)),
            "the checksum step is skipped": lambda d: step(d, A, "sha256sum -c").update({"if": False}),
            "the checksum may fail": lambda d: rerun(d, A, "sha256sum -c", "SHA256SUMS || exit 1\nsha256sum ./*",
                                                     "SHA256SUMS || true\nsha256sum ./*"),
            "no checksum": lambda d: step(d, A, "sha256sum -c").update(run="ls"),
            "hidden files are not counted": lambda d: rerun(d, A, "sha256sum -c", "ls -A | grep -c .", "ls | grep -c ."),
            "SHA256SUMS may name other files": lambda d: rerun(d, A, "sha256sum -c", "cmp ", "true "),
            "signing on always()": lambda d: step(d, A, sign).update({"if": "always()"}),
            "signing may fail quietly": lambda d: step(d, A, sign).update({"continue-on-error": True}),
            "the action by tag": lambda d: step(d, A, sign).update(uses="actions/attest@v4"),
            "the action at another commit": lambda d: step(d, A, sign).update(uses="actions/attest@" + "0" * 40),
            "another action signs": lambda d: step(d, A, sign).update(
                uses="someone/attest@1e69f48acb82d1966a394da916b4c1698aa569d6"),
            "a second signing action": lambda d: d["jobs"][A]["steps"].append(
                {"uses": "actions/provenance@" + "1" * 40, "with": {"subject-path": "x"}}),
            "attest signs the workspace": lambda d: step(d, A, sign)["with"].update({"subject-path": "**/*"}),
            "attest signs above dist": lambda d: step(d, A, sign)["with"].update(
                {"subject-path": "${{ runner.temp }}/package/dist/../../**"}),
            "attest also signs the notices": lambda d: step(d, A, sign)["with"].update(
                {"subject-path": step(d, A, sign)["with"]["subject-path"] + "${{ runner.temp }}/package/notices/*\n"}),
            "a claim of its own": lambda d: step(d, A, sign)["with"].update(
                {"predicate-type": "https://example.com/x", "predicate": "{}"}),
            "push-to-registry": lambda d: step(d, A, sign)["with"].update({"push-to-registry": True}),
            "attest checks out": lambda d: d["jobs"][A]["steps"].insert(0, {"uses": "actions/checkout@v4"}),
            "attest checks out by commit": lambda d: d["jobs"][A]["steps"].insert(
                0, {"uses": "actions/checkout@" + "2" * 40}),
            "attest runs a script": lambda d: d["jobs"][A]["steps"].insert(
                1, {"run": "sh scripts/stock_package.sh majors"}),
            "attest clones and runs": lambda d: d["jobs"][A]["steps"].insert(
                1, {"run": 'git clone "$GITHUB_SERVER_URL/$GITHUB_REPOSITORY" r && make -C r sign'}),
            "attest pipes a download to a shell": lambda d: d["jobs"][A]["steps"].insert(
                1, {"run": "curl -s https://example.com/x | sh"}),
            "attest runs a file of the artifact": lambda d: d["jobs"][A]["steps"].insert(
                2, {"run": 'sh "$RUNNER_TEMP/package/dist/run.sh"'}),
            "an expression in attest's shell": lambda d: rerun(d, A, "sha256sum -c", '"$MAJOR"', "${{ matrix.major }}"),
            "attest downloads every artifact": lambda d: step(d, A, "actions/download-artifact@")["with"].pop("name"),
            "attest downloads another run's artifact": lambda d: step(d, A, "actions/download-artifact@")["with"].update(
                {"run-id": "1", "repository": "someone/else", "github-token": "x"}),
            "the download by tag": lambda d: step(d, A, "actions/download-artifact@").update(
                uses="actions/download-artifact@v4"),
            # the steps of verify-attestations
            "verified from the start": lambda d: rerun(d, V, "Each file has", "ok=no", "ok=yes"),
            "the positive step is skipped": lambda d: step(d, V, "Each file has").update({"if": False}),
            "a verify step may fail quietly": lambda d: step(d, V, "Each file has").update({"continue-on-error": True}),
            "a missing attestation passes": lambda d: rerun(
                d, V, "Each file has", '[ "$ok" = yes ] || { echo "FAIL: no attestation verifies for $f" >&2; exit 1; }',
                'true'),
            "another signer": lambda d: d["jobs"][V]["env"].update(IDENTITY=VERIFY_ATTESTATIONS["env"]["OTHER_IDENTITY"]),
            "the refusals are gone": lambda d: d["jobs"][V]["steps"].__delitem__(slice(3, None)),
            "one refusal is gone": lambda d: d["jobs"][V]["steps"].remove(step(d, V, "Another ref is refused")),
            "a refusal for any reason": lambda d: rerun(d, V, "Another commit is refused",
                                                        "grep -q 'expected SourceRepositoryDigest to be'", "true"),
            "a refusal asks the store": lambda d: rerun(d, V, "Another commit is refused",
                                                        '--bundle "$RUNNER_TEMP/attestation.jsonl"', ""),
            "the kept file is not verified": lambda d: rerun(d, V, kept, "gh attestation verify", "true"),
            "an empty kept file passes": lambda d: rerun(d, V, kept, '[ -s "$1" ]', "true"),
            "a failed download passes": lambda d: rerun(
                d, V, kept, '|| { echo "FAIL: the attestation could not be downloaded" >&2; exit 1; }', "|| true"),
            "verify's download by tag": lambda d: step(d, V, "actions/download-artifact@").update(
                uses="actions/download-artifact@v4"),
        }
        for pin in ('--repo "$GITHUB_REPOSITORY"', '--cert-identity "$IDENTITY"', '--source-ref "$GITHUB_REF"',
                    '--source-digest "$GITHUB_SHA"', "--deny-self-hosted-runners"):
            cases["verify without " + pin.split()[0]] = (
                lambda p: lambda d: rerun(d, V, "Each file has", p, ""))(pin)
        for name in ('anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz', "anvai-lake-fdw-*-source.zip", "SHA256SUMS; do"):
            cases["verify skips " + name] = (
                lambda n: lambda d: rerun(d, V, "Each file has", n, "nothing"))(name)
        self.assertGreater(len(cases), 160)  # 172 when this was written
        for name, change in cases.items():
            with self.subTest(name):
                self.assertNotEqual(broken(change), [], name + " was not caught")

    def test_a_text_read_two_ways_is_named(self):
        source = text()
        good = ("  pull_request:\n    branches: [lakehouse-dev, main]\n  workflow_dispatch:\n"
                "    inputs:\n      attest: {description: x, type: boolean, default: false}\n"
                "      push_image: {description: x, type: boolean, default: false}\n"
                "  push:\n    tags: ['v[0-9]+.[0-9]+.[0-9]+', 'v[0-9]+.[0-9]+.[0-9]+-rc.[0-9]+']\n")

        def in_attest(old, new):
            # the first occurrence after the attest job begins
            at = source.index("\n  attest:\n    name: attest")
            assert old in source[at:], old
            return source[:at] + source[at:].replace(old, new, 1)
        cases = {
            "permissions twice, the wide one first": swap(
                source, "\npermissions:\n  contents: read\n", "\npermissions: write-all\n\npermissions:\n  contents: read\n"),
            "permissions twice, the wide one last": swap(
                source, "\npermissions:\n  contents: read\n", "\npermissions:\n  contents: read\n\npermissions: write-all\n"),
            "attest twice": swap(
                source, "\n  attest:\n    name: attest",
                "\n  attest:\n    runs-on: ubuntu-24.04\n    permissions: {id-token: write}\n"
                "    steps: [{run: 'true'}]\n\n  attest:\n    name: attest"),
            "a step's run twice": swap(
                source, "      - name: The files are the three verify-artifacts checked\n        run: |\n",
                "      - name: The files are the three verify-artifacts checked\n        run: 'true'\n        run: |\n"),
            "create under on, the good events under true": swap(
                source, "\non:\n  pull_request:\n", "\non:\n  create:\n  pull_request:\n") + "\ntrue:\n" + good,
            "the events under true alone": swap(source, "\non:\n  pull_request:\n", "\ntrue:\n  pull_request:\n"),
            "the events under yes": swap(source, "\non:\n  pull_request:\n", "\nyes:\n  pull_request:\n"),
            "the default is off": attest_default(source, "        default: off\n"),
            "the default is no": attest_default(source, "        default: no\n"),
            "the default is the word false": attest_default(source, "        default: 'false'\n"),
            "a merge key in attest": swap(
                source, "\n  attest:\n    name: attest", "\n  attest:\n    <<: {continue-on-error: true}\n    name: attest"),
            "continue-on-error is on in verify-attestations": swap(
                source, "    needs: [majors, attest]\n", "    needs: [majors, attest]\n    continue-on-error: on\n"),
            # spellings of booleans and numbers
            "the default is !!bool off": attest_default(source, "        default: !!bool off\n"),
            "the default is !!bool no": attest_default(source, "        default: !!bool no\n"),
            "the default is 0": attest_default(source, "        default: 0\n"),
            "attest's timeout is 012": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: 012\n"),
            "attest's timeout is 0xA": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: 0xA\n"),
            "attest's timeout is 1_0": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: 1_0\n"),
            "attest's timeout is 0b1010": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: 0b1010\n"),
            "attest's timeout is 10.0": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: 10.0\n"),
            "attest's timeout is !!int 0xA": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: !!int 0xA\n"),
            "attest's fail-fast is 0": in_attest("      fail-fast: false\n", "      fail-fast: 0\n"),
            "attest's fail-fast is 0.0": in_attest("      fail-fast: false\n", "      fail-fast: 0.0\n"),
            "attest's fail-fast is !!bool off": in_attest("      fail-fast: false\n", "      fail-fast: !!bool off\n"),
            "cancel-in-progress is 1": swap(source, "  cancel-in-progress: true\n", "  cancel-in-progress: 1\n"),
            "cancel-in-progress is !!bool yes": swap(
                source, "  cancel-in-progress: true\n", "  cancel-in-progress: !!bool yes\n"),
            # a tag on a scalar that is not plain, and the tag "!"
            "the default is !!bool \"true\\n\"": attest_default(source, '        default: !!bool "true\\n"\n'),
            "the default is !!bool \"TRUE\\n\"": attest_default(source, '        default: !!bool "TRUE\\n"\n'),
            "the default is a tagged block": attest_default(source, "        default: !!bool |\n          true\n"),
            "the default is ! \"true\\n\"": attest_default(source, '        default: ! "true\\n"\n'),
            "the default is ! \"false\"": attest_default(source, '        default: ! "false"\n'),
            "the default is ! false": attest_default(source, "        default: ! false\n"),
            "attest's timeout is !!int \"10\\n\"": in_attest("    timeout-minutes: 10\n", '    timeout-minutes: !!int "10\\n"\n'),
            "attest's fail-fast is !!bool \"false\\n\"": in_attest("      fail-fast: false\n", '      fail-fast: !!bool "false\\n"\n'),
            # other shapes
            "a key that is a list": swap(source, "\npermissions:\n  contents: read\n", "\npermissions:\n  ? [a, b]\n  : read\n"),
            "the inputs are a list": swap(
                source, "    inputs:\n      attest:\n", "    inputs: [attest]\n    unused:\n      attest:\n"),
            "attest's timeout is a timestamp": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: !!timestamp 2001-01-01\n"),
            "quickstart's needs is a mapping": swap(
                source, "    needs: [majors, quickstart-major, verify-artifacts]\n",
                "    needs: {majors: , quickstart-major: , verify-artifacts: }\n"),
            "a ninth job": source + "\n  extra:\n    runs-on: ubuntu-24.04\n    steps: [{run: 'true'}]\n",
            "the input is required": attest_default(source, "        default: false\n        required: true\n"),
            "a second default in another case": attest_default(source, "        default: false\n        Default: true\n"),
        }
        for name, changed in cases.items():
            with self.subTest(name):
                self.assertNotEqual(problems_of(changed), [], name + " was not caught")

    def test_a_breakage_carried_into_the_copy_is_still_named(self):
        # a job and its copy changed together
        def both(change):
            doc = copy.deepcopy(load())
            change(doc)
            saved = {name: copy.deepcopy(held) for name, held in HELD.items()}
            try:
                for name, held in HELD.items():
                    held.clear()
                    held.update(copy.deepcopy(doc["jobs"][name]))
                return problems(doc)
            finally:
                for name, held in HELD.items():
                    held.clear()
                    held.update(saved[name])
        cases = {
            "no guard": lambda d: d["jobs"]["attest"].pop("if"),
            "always()": lambda d: d["jobs"]["attest"].update({"if": "always() && " + GUARD}),
            "more permissions": lambda d: d["jobs"]["attest"]["permissions"].update(contents="write"),
            "verify may sign": lambda d: d["jobs"]["verify-attestations"]["permissions"].update({"id-token": "write"}),
            "an action by tag": lambda d: d["jobs"]["attest"]["steps"][0].update(uses="actions/download-artifact@v4"),
            "an expression in a shell": lambda d: rerun(d, "attest", "sha256sum -c", '"$MAJOR"', "${{ matrix.major }}"),
            "a skipped step": lambda d: d["jobs"]["attest"]["steps"][1].update({"if": False}),
            "a container": lambda d: d["jobs"]["attest"].update(container="ubuntu:24.04"),
            "self-hosted": lambda d: d["jobs"]["attest"].update({"runs-on": "self-hosted"}),
            "verify-artifacts may fail quietly": lambda d: d["jobs"]["verify-artifacts"].update(
                {"continue-on-error": True}),
            "a verify-artifacts step is skipped": lambda d: d["jobs"]["verify-artifacts"]["steps"][2].update(
                {"if": False}),
            "verify-artifacts with a shell of its own": lambda d: d["jobs"]["verify-artifacts"].update(
                defaults={"run": {"shell": "true {0}"}}),
            "verify-artifacts may sign": lambda d: d["jobs"]["verify-artifacts"].update(
                permissions={"id-token": "write"}),
            "verify-artifacts beside the build": lambda d: d["jobs"]["verify-artifacts"].update(needs=["majors"]),
            "verify-artifacts' needs is a mapping": lambda d: d["jobs"]["verify-artifacts"].update(
                needs={"majors": None, "quickstart-major": None}),
            # the jobs that publish
            "a draft on every run": lambda d: d["jobs"]["release-draft"].pop("if"),
            "a draft on a manual run": lambda d: d["jobs"]["release-draft"].update({"if": GUARD}),
            "a draft before the signatures are checked": lambda d: d["jobs"]["release-draft"].update(
                needs=["majors", "verify-artifacts"]),
            "the draft job may write packages": lambda d: d["jobs"]["release-draft"]["permissions"].update(
                packages="write"),
            "the draft's download by tag": lambda d: d["jobs"]["release-draft"]["steps"][0].update(
                uses="actions/download-artifact@v4"),
            "an expression in the draft's shell": lambda d: rerun(
                d, "release-draft", "gh release create", '"$GITHUB_REF_NAME" --repo', "${{ github.ref_name }} --repo"),
            "a skipped step of the draft job": lambda d: d["jobs"]["release-draft"]["steps"][1].update({"if": False}),
            "the draft job in a container": lambda d: d["jobs"]["release-draft"].update(container="ubuntu:24.04"),
            "an image on any ref": lambda d: d["jobs"]["image"].update(
                {"if": "github.event_name == 'workflow_dispatch' && inputs.push_image == true"}),
            "an image on a tag's push": lambda d: d["jobs"]["image"].update({"if": TAG}),
            "an image before the package is verified": lambda d: d["jobs"]["image"].update(needs=["majors"]),
            "the image job may write contents": lambda d: d["jobs"]["image"]["permissions"].update(contents="write"),
            "the image's checkout by tag": lambda d: d["jobs"]["image"]["steps"][0].update(uses="actions/checkout@v4"),
            "the token for the whole image job": lambda d: d["jobs"]["image"]["env"].update(
                REGISTRY_TOKEN="${{ github.token }}"),
            "the token for the build step": lambda d: d["jobs"]["image"]["steps"][1].update(
                env={"REGISTRY_TOKEN": "${{ github.token }}"}),
            "an expression in the image's shell": lambda d: rerun(
                d, "image", "docker build", '"$MAJOR"', "${{ matrix.major }}"),
            "the image job on a self-hosted runner": lambda d: d["jobs"]["image"].update({"runs-on": "self-hosted"}),
            "the token by its secret's name": lambda d: d["jobs"]["image"]["env"].update(
                X="${{ secrets.GITHUB_TOKEN }}"),
            "a second step holds the text docker login": lambda d: d["jobs"]["image"]["steps"][1].update(
                run="# docker login\n" + d["jobs"]["image"]["steps"][1]["run"],
                env={"REGISTRY_TOKEN": "${{ github.token }}"}),
            "the login step is given more": lambda d: d["jobs"]["image"]["steps"][2]["env"].update(X="1"),
            "the image's checkout keeps credentials": lambda d: d["jobs"]["image"]["steps"][0]["with"].update(
                {"persist-credentials": True}),
            "the image's checkout is given a token": lambda d: d["jobs"]["image"]["steps"][0]["with"].update(
                token="${{ github.token }}"),
            "the token for the whole draft job": lambda d: d["jobs"]["release-draft"]["env"].update(
                GH_TOKEN="${{ github.token }}"),
            "the token for the gathering step": lambda d: d["jobs"]["release-draft"]["steps"][1].update(
                env={"GH_TOKEN": "${{ github.token }}"}),
            "the token for a step without a name": lambda d: d["jobs"]["release-draft"]["steps"].append(
                {"run": "true", "env": {"GH_TOKEN": "${{ github.token }}"}}),
            "the draft's download is given a token": lambda d: d["jobs"]["release-draft"]["steps"][0]["with"].update(
                {"github-token": "${{ github.token }}"}),
            "the draft job takes any tag": lambda d: rerun(d, "release-draft", "Gather", "grep -Eqx", "grep -Eq"),
            "the image job takes any tag": lambda d: rerun(d, "image", "docker build", "(-rc\\.[0-9]+)?", "(-.*)?"),
            "two image runs for one tag at once": lambda d: d["jobs"]["image"].pop("concurrency"),
            "a newer image run cancels an older one": lambda d: d["jobs"]["image"]["concurrency"].update(
                {"cancel-in-progress": True}),
        }
        for name, change in cases.items():
            with self.subTest(name):
                self.assertNotEqual(both(change), [], name + " was not caught")


if __name__ == "__main__":
    unittest.main()
