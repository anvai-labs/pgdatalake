#!/usr/bin/env python3
"""A tripwire for review on three jobs of the package workflow.

The attest path of .github/workflows/stock-package.yml does not run on a pull
request. This test reads the workflow's text with the loader below and reports
a problem when a parsed value differs from a value written in this file. What
it is for: a change to one of three jobs, or to the top-level settings listed
below, turns the majors job red until the copy held here is changed in the
same diff, and that diff is where a reviewer looks.

It is not a security boundary. The boundary is the job's own permissions and
the event guard as GitHub enforces them, and no test here shows how GitHub
reads or enforces a workflow. The loader is this test's; a text that it and
GitHub read differently may exist.

What problems() does, in its order. "Equals" is same(): both values as
typed() writes them, where a scalar carries its Python type and a mapping's
keys are sorted.

 1. The set of top-level keys equals TOP.
 2. env equals ENV.
 3. The set of keys under on equals {pull_request, workflow_dispatch}.
 4. The keys of workflow_dispatch equal {inputs}, those of inputs {attest},
    those of attest {description, type, default}; type equals "boolean" and
    default equals False.
 5. permissions equals {contents: read}; concurrency equals
    {group: GROUP, cancel-in-progress: True}.
 6. The set of job names equals JOBS.
 7. Each of the jobs verify-artifacts, attest and verify-attestations equals
    its copy in HELD.
 8. For attest and verify-attestations: "if" equals GUARD; a step's "uses",
    where present, matches USES (owner/name@ and 40 hex digits); a step's
    "run" does not contain "${{"; a step's keys are among name, uses, with,
    run; the job's keys are among name, needs, if, runs-on, timeout-minutes,
    permissions, strategy, env, steps; runs-on equals "ubuntu-24.04";
    permissions equal the two mappings written in the code.
 9. For each of the other four jobs: the job has no key "permissions"; it has
    no step whose "uses", lower-cased, contains "attest"; it has no step whose
    "run" contains the text "gh attestation".
10. For verify-artifacts: the job's keys and its steps' keys are among two
    lists; needs equals [majors, quickstart-major]; some step's "run"
    contains the text "sha256sum -c --strict SHA256SUMS".
11. The needs of quickstart equal [majors, quickstart-major,
    verify-artifacts].

Items 8 to 11 do not rest on the copies, so they are applied as well when a
job and its copy are changed together.

problems_of() does the same for a text. A text the loader refuses, and a
parsed document that problems() does not handle (it raises TypeError,
AttributeError or RecursionError), is reported as "not read". Two texts the
loader reads to equal values (a comment, an anchor with its alias, another
quoting or layout) are one workflow to this test.

Not held and not compared:

- What is built: the jobs majors and quickstart-major, the upload of the
  artifact, and the scripts and files they run. A change to them changes
  what a later run signs without failing this test. Of those two jobs and of
  quickstart this test looks at what items 9 and 11 name; a key of theirs
  spelled in another case, or one GitHub does not know, is left to GitHub.
- The quickstart job's script and condition.
- The pull_request event's branches and paths, including the lines that
  make this test run when the workflow changes; the input's description; the
  workflow's name.
- verify-artifacts is held as it is, with actions named by tag and the major
  written into its shell; item 8 is not applied to it.
- That the jobs work when run, that the commits named are the actions meant,
  or that a copy below is a good job.
- An action or a command that signs or verifies under a name or a spelling
  item 9 does not match.
"""
import copy
import json
import os
import re
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOW = os.path.join(ROOT, ".github/workflows/stock-package.yml")

GUARD = "github.event_name == 'workflow_dispatch' && inputs.attest == true"
GROUP = ("stock-package-${{ github.event_name == 'workflow_dispatch' && inputs.attest == true"
         " && github.run_id || github.ref }}")
TOP = {"name", "on", "concurrency", "permissions", "env", "jobs"}
ENV = {"COMPOSE_FILE": "src/backend/access/lakehouse/stock/docker/compose.yml"}

# The three jobs, as load() reads them. Comments are not part of them.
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
 'if': "github.event_name == 'workflow_dispatch' && inputs.attest == true",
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
 'if': "github.event_name == 'workflow_dispatch' && inputs.attest == true",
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


SIGNING = ("attest", "verify-attestations")
HELD = {"verify-artifacts": VERIFY_ARTIFACTS, "attest": ATTEST, "verify-attestations": VERIFY_ATTESTATIONS}
JOBS = {"majors", "quickstart-major", "quickstart"} | set(HELD)


BOOL = re.compile(r"(?:true|True|TRUE|false|False|FALSE)\Z")
INT = re.compile(r"[-+]?(?:0|[1-9][0-9]*)\Z")
FLOAT = re.compile(r"(?:[-+]?(?:[0-9]+\.[0-9]*|\.[0-9]+)(?:[eE][-+]?[0-9]+)?|[-+]?[0-9]+[eE][-+]?[0-9]+)\Z")
USES = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}\Z")


class Loader(yaml.SafeLoader):
    """This test's reading of YAML. It is not GitHub's reader.

    What the code below does, beyond yaml.SafeLoader:

    - compose_scalar_node raises for a scalar that carries the tag "!", and
      for a scalar that carries any tag and is not written plain (quoted, or
      a block).
    - construct_mapping raises when a key occurs twice in one mapping.
    - SafeLoader's implicit resolvers for bool, int, float and timestamp are
      removed. In their place a plain untagged scalar that matches BOOL, INT
      or FLOAT (the patterns above, matched to the end of the scalar) is a
      bool, an int read as decimal, or a float. A plain untagged scalar that
      matches none of them is a str; that includes on, off, yes, no, 012,
      0xA, 0b1010, 1_0, .inf and dates.
    - Under an explicit !!bool, !!int or !!float a scalar that does not match
      the same pattern raises.
    - A merge key ("<<") raises, because construct_mapping constructs each
      key and no constructor is registered for it.
    """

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
    """A value as text in which a scalar carries its Python type: 0, 0.0, False and "0" give four texts."""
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
    return [n] if isinstance(n, str) else list(n)


def problems(doc):
    """The items of the module docstring, in their order; each problem as a sentence."""
    out = []
    if not isinstance(doc, dict) or set(doc) != TOP:
        out.append("the workflow's top-level keys differ from name, on, concurrency, permissions, env, jobs")
        return out
    if not same(doc["env"], ENV):
        out.append("the workflow's own env differs from the one written in this test")
    events = doc["on"]
    if not isinstance(events, dict) or set(events) != {"pull_request", "workflow_dispatch"}:
        out.append("the workflow starts on something other than pull_request and workflow_dispatch")
        return out
    dispatch = events["workflow_dispatch"] or {}
    inputs = dispatch.get("inputs") or {}
    if set(dispatch) != {"inputs"} or set(inputs) != {"attest"}:
        out.append("workflow_dispatch has something other than the one input attest")
    attest_input = inputs.get("attest") or {}
    if not isinstance(attest_input, dict) or set(attest_input) != {"description", "type", "default"}:
        out.append("the input attest has keys other than description, type, default")
        return out
    if not same(attest_input["type"], "boolean") or not same(attest_input["default"], False):
        out.append("the input attest is not a boolean whose default is the boolean false")
    if not same(doc["permissions"], {"contents": "read"}):
        out.append("the workflow's own permissions differ from contents: read")
    if not same(doc["concurrency"], {"group": GROUP, "cancel-in-progress": True}):
        out.append("the concurrency setting is not the one that keeps a signing run apart")

    jobs = doc["jobs"]
    if not isinstance(jobs, dict) or set(jobs) != JOBS:
        out.append("the job names differ from majors, quickstart-major, verify-artifacts, quickstart, "
                   "attest, verify-attestations")
    if out:
        return out

    # item 7
    for name, held in HELD.items():
        if not same(jobs[name], held):
            out.append("the job %s differs from the copy this test holds" % name)

    # item 8: applied to the jobs themselves, so also to a copy changed with its job
    for name in SIGNING:
        job = jobs[name]
        if not same(job.get("if"), GUARD):
            out.append("%s is not limited to a manual run with the input set" % name)
        for step in job.get("steps", []):
            if "uses" in step and not USES.fullmatch(str(step["uses"])):
                out.append("%s names an action otherwise than by commit" % name)
            if "${{" in str(step.get("run", "")):
                out.append("%s writes an expression into a shell" % name)
            if set(step) - {"name", "uses", "with", "run"}:
                out.append("a step of %s has a key other than name, uses, with, run" % name)
        if set(job) - {"name", "needs", "if", "runs-on", "timeout-minutes", "permissions", "strategy", "env", "steps"}:
            out.append("%s has a key this test does not know" % name)
        if not same(job.get("runs-on"), "ubuntu-24.04"):
            out.append("%s does not run on the hosted runner named" % name)
    if not same(jobs["attest"].get("permissions"), {"contents": "read", "id-token": "write", "attestations": "write"}):
        out.append("attest's permissions differ from contents: read, id-token: write, attestations: write")
    if not same(jobs["verify-attestations"].get("permissions"), {"contents": "read", "attestations": "read"}):
        out.append("verify-attestations' permissions differ from contents: read, attestations: read")

    # item 9: the other four jobs, by key and by text
    for name, job in jobs.items():
        if name in SIGNING:
            continue
        if "permissions" in job:
            out.append("the job %s sets permissions of its own" % name)
        for step in job.get("steps", []):
            if "attest" in str(step.get("uses", "")).lower():
                out.append("a step of the job %s names an action with attest in its name" % name)
            if "gh attestation" in str(step.get("run", "")):
                out.append("a script of the job %s holds the text gh attestation" % name)

    # item 10
    checked = jobs["verify-artifacts"]
    if set(checked) - {"name", "needs", "runs-on", "timeout-minutes", "strategy", "steps"} or any(
            set(s) - {"name", "uses", "with", "run"} for s in checked.get("steps", [])):
        out.append("verify-artifacts, or a step of it, has a key other than the ones it has today")
    if not same(needs(checked), ["majors", "quickstart-major"]):
        out.append("verify-artifacts does not wait for majors and quickstart-major")
    if not any("sha256sum -c --strict SHA256SUMS" in str(s.get("run", "")) for s in checked.get("steps", [])):
        out.append("verify-artifacts does not name the checksum command")

    # item 11: on a pull request attest and verify-attestations are skipped
    if not same(needs(jobs["quickstart"]), ["majors", "quickstart-major", "verify-artifacts"]):
        out.append("the quickstart check waits for something other than majors, quickstart-major, verify-artifacts")
    return out


def problems_of(source):
    """The same for a text; what the loader refuses or problems() does not handle is "not read"."""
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


def swap(source, old, new):
    assert source.count(old) == 1, old
    return source.replace(old, new)


class Workflow(unittest.TestCase):
    def test_the_committed_workflow_has_no_problem(self):
        self.assertEqual(problems(load()), [])
        self.assertEqual(problems_of(text()), [])

    def test_the_copies_meet_the_rules_on_their_own(self):
        # a workflow whose three jobs are the copies themselves has no problem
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
            "a tag starts it": lambda d: d["on"].update(push={"tags": ["v*"]}),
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
        self.assertGreater(len(cases), 100)
        for name, change in cases.items():
            with self.subTest(name):
                self.assertNotEqual(broken(change), [], name + " was not caught")

    def test_a_text_read_two_ways_is_named(self):
        # texts, where a parsed copy does not show the case: a key written
        # twice, spellings of booleans and numbers, tags, a merge key, and
        # shapes problems() does not handle
        source = text()
        good = ("  pull_request:\n    branches: [lakehouse-dev, main]\n  workflow_dispatch:\n"
                "    inputs:\n      attest: {description: x, type: boolean, default: false}\n")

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
            "push under on, the good events under true": swap(
                source, "\non:\n  pull_request:\n", "\non:\n  push:\n  pull_request:\n") + "\ntrue:\n" + good,
            "the events under true alone": swap(source, "\non:\n  pull_request:\n", "\ntrue:\n  pull_request:\n"),
            "the events under yes": swap(source, "\non:\n  pull_request:\n", "\nyes:\n  pull_request:\n"),
            "the default is off": swap(source, "        default: false\n", "        default: off\n"),
            "the default is no": swap(source, "        default: false\n", "        default: no\n"),
            "the default is the word false": swap(source, "        default: false\n", "        default: 'false'\n"),
            "a merge key in attest": swap(
                source, "\n  attest:\n    name: attest", "\n  attest:\n    <<: {continue-on-error: true}\n    name: attest"),
            "fail-fast is on": swap(
                source, "    needs: [majors, attest]\n", "    needs: [majors, attest]\n    continue-on-error: on\n"),
            # spellings PyYAML reads as the held boolean or number
            "the default is !!bool off": swap(source, "        default: false\n", "        default: !!bool off\n"),
            "the default is !!bool no": swap(source, "        default: false\n", "        default: !!bool no\n"),
            "the default is 0": swap(source, "        default: false\n", "        default: 0\n"),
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
            "the default is !!bool \"true\\n\"": swap(source, "        default: false\n", '        default: !!bool "true\\n"\n'),
            "the default is !!bool \"TRUE\\n\"": swap(source, "        default: false\n", '        default: !!bool "TRUE\\n"\n'),
            "the default is a tagged block": swap(
                source, "        default: false\n", "        default: !!bool |\n          true\n"),
            "the default is ! \"true\\n\"": swap(source, "        default: false\n", '        default: ! "true\\n"\n'),
            "the default is ! \"false\"": swap(source, "        default: false\n", '        default: ! "false"\n'),
            "the default is ! false": swap(source, "        default: false\n", "        default: ! false\n"),
            "attest's timeout is !!int \"10\\n\"": in_attest("    timeout-minutes: 10\n", '    timeout-minutes: !!int "10\\n"\n'),
            "attest's fail-fast is !!bool \"false\\n\"": in_attest("      fail-fast: false\n", '      fail-fast: !!bool "false\\n"\n'),
            # shapes problems() does not handle
            "a key that is a list": swap(source, "\npermissions:\n  contents: read\n", "\npermissions:\n  ? [a, b]\n  : read\n"),
            "the inputs are a list": swap(
                source, "    inputs:\n      attest:\n", "    inputs: [attest]\n    unused:\n      attest:\n"),
            "attest's timeout is a timestamp": in_attest("    timeout-minutes: 10\n", "    timeout-minutes: !!timestamp 2001-01-01\n"),
            "a seventh job": source + "\n  extra:\n    runs-on: ubuntu-24.04\n    steps: [{run: 'true'}]\n",
            "the input is required": swap(source, "        default: false\n", "        default: false\n        required: true\n"),
            "a second default in another case": swap(
                source, "        default: false\n", "        default: false\n        Default: true\n"),
        }
        for name, changed in cases.items():
            with self.subTest(name):
                self.assertNotEqual(problems_of(changed), [], name + " was not caught")

    def test_a_breakage_carried_into_the_copy_is_still_named(self):
        # a job and its copy changed together: items 8 to 11 name these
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
        }
        for name, change in cases.items():
            with self.subTest(name):
                self.assertNotEqual(both(change), [], name + " was not caught")


if __name__ == "__main__":
    unittest.main()
