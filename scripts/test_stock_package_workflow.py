#!/usr/bin/env python3
"""The package workflow signs an attestation only where its two jobs say.

The attest path of .github/workflows/stock-package.yml cannot run on a pull
request, so no pull request's checks exercise it. What can be checked without
running it is its text. This test holds a copy of the two jobs that sign and
verify, attest and verify-attestations, and requires the workflow's jobs to
equal them whole: every key of the job, the steps in their order, every key
and value of each step. A change to either job therefore fails here until the
copy below is changed with it, in the same reviewed diff. Around the two jobs
it compares a short list of things by rule: the events that start the
workflow, the input, the workflow's own permissions and concurrency group,
that no other job holds a permission, signs or verifies, what verify-artifacts
and the quickstart check wait for, and that the two jobs name every action by
commit and write no expression into a shell.

It does not show that the jobs work when run, that the commits named are the
actions meant, or that the copy below is a good job: only that the workflow
and the copy agree, and that the rules around them hold.
"""
import copy
import os
import re
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOW = os.path.join(ROOT, ".github/workflows/stock-package.yml")

GUARD = "github.event_name == 'workflow_dispatch' && inputs.attest == true"
GROUP = ("stock-package-${{ github.event_name == 'workflow_dispatch' && inputs.attest == true"
         " && github.run_id || github.ref }}")

# The two jobs, as yaml.safe_load reads them. Comments are not part of them.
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
                   'ls anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz anvai-lake-fdw-*-source.zip SHA256SUMS '
                   '>/dev/null || exit 1\n'
                   '# SHA256SUMS names exactly the other two files, and both match\n'
                   'sed \'s/^[0-9a-f]\\{64\\}  //\' SHA256SUMS | sort > "$RUNNER_TEMP/summed" || exit 1\n'
                   'ls -A | grep -vx SHA256SUMS | sort > "$RUNNER_TEMP/present" || exit 1\n'
                   'cmp "$RUNNER_TEMP/summed" "$RUNNER_TEMP/present" \\\n'
                   '    || { echo "FAIL: SHA256SUMS does not name exactly the tarball and the source '
                   'archive" >&2; exit 1; }\n'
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
                   'for f in anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz anvai-lake-fdw-*-source.zip SHA256SUMS; '
                   'do\n'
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
           {'name': 'Another workflow file as the signer is refused',
            'run': 'cd "$RUNNER_TEMP/package/dist" || exit 1\n'
                   'for f in anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz; do\n'
                   '    out=$(gh attestation verify "$f" --repo "$GITHUB_REPOSITORY" \\\n'
                   '              --cert-identity "$OTHER_IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '              --source-digest "$GITHUB_SHA" --deny-self-hosted-runners 2>&1) \\\n'
                   '        && { echo "FAIL: $f verified with another workflow as its signer" >&2; exit 1; '
                   '}\n'
                   '    printf \'%s\\n\' "$out"\n'
                   '    printf \'%s\\n\' "$out" | grep -q \'verifying with issuer\' \\\n'
                   '        || { echo "FAIL: refused, but not for the signer" >&2; exit 1; }\n'
                   'done\n'},
           {'name': 'Another commit is refused',
            'run': 'cd "$RUNNER_TEMP/package/dist" || exit 1\n'
                   'for f in anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz; do\n'
                   '    out=$(gh attestation verify "$f" --repo "$GITHUB_REPOSITORY" \\\n'
                   '              --cert-identity "$IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '              --source-digest 0000000000000000000000000000000000000000 \\\n'
                   '              --deny-self-hosted-runners 2>&1) \\\n'
                   '        && { echo "FAIL: $f verified with another commit as its source" >&2; exit 1; }\n'
                   '    printf \'%s\\n\' "$out"\n'
                   '    printf \'%s\\n\' "$out" | grep -q \'expected SourceRepositoryDigest to be\' \\\n'
                   '        || { echo "FAIL: refused, but not for the commit" >&2; exit 1; }\n'
                   'done\n'},
           {'name': 'A changed file is refused',
            'run': 'cd "$RUNNER_TEMP/package/dist" || exit 1\n'
                   'for f in anvai-lake-fdw-*-pg"$MAJOR"-*.tar.gz; do\n'
                   '    cp "$f" "$RUNNER_TEMP/changed.tar.gz" || exit 1\n'
                   '    printf x >> "$RUNNER_TEMP/changed.tar.gz" || exit 1\n'
                   '    out=$(gh attestation verify "$RUNNER_TEMP/changed.tar.gz" --repo '
                   '"$GITHUB_REPOSITORY" \\\n'
                   '              --cert-identity "$IDENTITY" --source-ref "$GITHUB_REF" \\\n'
                   '              --source-digest "$GITHUB_SHA" --deny-self-hosted-runners 2>&1) \\\n'
                   '        && { echo "FAIL: a changed copy of $f verified" >&2; exit 1; }\n'
                   '    printf \'%s\\n\' "$out"\n'
                   '    printf \'%s\\n\' "$out" | grep -q \'no attestations found\' \\\n'
                   '        || { echo "FAIL: refused, but not for the digest" >&2; exit 1; }\n'
                   'done\n'}]}


SIGNING = ("attest", "verify-attestations")


def load():
    with open(WORKFLOW, encoding="utf-8") as f:
        doc = yaml.safe_load(f)
    # YAML 1.1 reads the key "on" as the boolean true
    if True in doc:
        doc["on"] = doc.pop(True)
    return doc


def needs(job):
    n = job.get("needs", [])
    return [n] if isinstance(n, str) else list(n)


def problems(doc):
    """What differs from the copy above or breaks a rule around it, as sentences."""
    out = []
    events = doc.get("on")
    if not isinstance(events, dict) or set(events) != {"pull_request", "workflow_dispatch"}:
        out.append("the workflow starts on something other than pull_request and workflow_dispatch")
        return out
    dispatch = events["workflow_dispatch"] or {}
    inputs = dispatch.get("inputs") or {}
    if set(dispatch) != {"inputs"} or set(inputs) != {"attest"}:
        out.append("workflow_dispatch has something other than the one input attest")
    attest_input = inputs.get("attest") or {}
    if attest_input.get("type") != "boolean" or attest_input.get("default") is not False:
        out.append("the input attest is not a boolean that defaults to false")
    if doc.get("permissions") != {"contents": "read"}:
        out.append("the workflow's own permissions are not contents: read alone")
    if doc.get("concurrency") != {"group": GROUP, "cancel-in-progress": True}:
        out.append("the concurrency group is not the one that keeps a signing run apart")

    jobs = doc.get("jobs") or {}
    for name in SIGNING + ("verify-artifacts", "quickstart", "majors", "quickstart-major"):
        if name not in jobs:
            out.append("the job %s is missing" % name)
    if out:
        return out

    # the two jobs equal the copies, whole
    if jobs["attest"] != ATTEST:
        out.append("the job attest differs from the copy this test holds")
    if jobs["verify-attestations"] != VERIFY_ATTESTATIONS:
        out.append("the job verify-attestations differs from the copy this test holds")

    # rules the copies must meet as well, so that a copy changed with the
    # workflow still fails where it should
    for name in SIGNING:
        job = jobs[name]
        if job.get("if") != GUARD:
            out.append("%s is not limited to a manual run with the input set" % name)
        for step in job.get("steps", []):
            if "uses" in step and not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}", str(step["uses"])):
                out.append("%s names an action otherwise than by commit" % name)
            if "${{" in str(step.get("run", "")):
                out.append("%s writes an expression into a shell" % name)
            if set(step) - {"name", "uses", "with", "run"}:
                out.append("a step of %s has a key other than name, uses, with, run" % name)
        if set(job) - {"name", "needs", "if", "runs-on", "timeout-minutes", "permissions", "strategy", "env", "steps"}:
            out.append("%s has a key this test does not know" % name)
        if job.get("runs-on") != "ubuntu-24.04":
            out.append("%s does not run on the hosted runner named" % name)
    if jobs["attest"].get("permissions") != {"contents": "read", "id-token": "write", "attestations": "write"}:
        out.append("attest does not hold exactly contents: read, id-token: write, attestations: write")
    if jobs["verify-attestations"].get("permissions") != {"contents": "read", "attestations": "read"}:
        out.append("verify-attestations does not hold exactly contents: read, attestations: read")

    # no other job holds a permission, signs or verifies
    for name, job in jobs.items():
        if name in SIGNING:
            continue
        if "permissions" in job:
            out.append("the job %s sets permissions of its own" % name)
        for step in job.get("steps", []):
            if "attest" in str(step.get("uses", "")):
                out.append("the job %s uses an attest action" % name)
            if "gh attestation" in str(step.get("run", "")):
                out.append("the job %s calls gh attestation" % name)

    # what the signing job waits for is itself not allowed to fail quietly
    checked = jobs["verify-artifacts"]
    if "continue-on-error" in checked or "if" in checked or any(
            "continue-on-error" in s or "if" in s for s in checked.get("steps", [])):
        out.append("verify-artifacts, or a step of it, may fail or be skipped without failing the run")
    if needs(checked) != ["majors", "quickstart-major"]:
        out.append("verify-artifacts does not wait for majors and quickstart-major")
    if not any("sha256sum -c --strict SHA256SUMS" in str(s.get("run", "")) for s in checked.get("steps", [])):
        out.append("verify-artifacts does not check the files against SHA256SUMS")

    # a pull request's quickstart check does not wait for jobs it never runs
    if needs(jobs["quickstart"]) != ["majors", "quickstart-major", "verify-artifacts"]:
        out.append("the quickstart check waits for something other than majors, quickstart-major, verify-artifacts")
    return out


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


class Workflow(unittest.TestCase):
    def test_the_committed_workflow_has_no_problem(self):
        self.assertEqual(problems(load()), [])

    def test_the_copies_meet_the_rules_on_their_own(self):
        # the rules are not satisfied by the workflow and the copy agreeing on
        # something else: a workflow made of the copies alone passes them
        doc = load()
        doc["jobs"]["attest"] = copy.deepcopy(ATTEST)
        doc["jobs"]["verify-attestations"] = copy.deepcopy(VERIFY_ATTESTATIONS)
        self.assertEqual(problems(doc), [])

    def test_each_breakage_is_named(self):
        A, V = "attest", "verify-attestations"
        sign = "actions/attest@"
        cases = {
            # what starts it, and with what
            "a tag starts it": lambda d: d["on"].update(push={"tags": ["v*"]}),
            "pull_request_target starts it": lambda d: d["on"].update(pull_request_target={}),
            "the input defaults to true": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(default=True),
            "the input is a string": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(type="string"),
            "a second input": lambda d: d["on"]["workflow_dispatch"]["inputs"].update(ref={"type": "string"}),
            "the workflow may write": lambda d: d["permissions"].update({"id-token": "write"}),
            "a signing run shares the ref's group": lambda d: d["concurrency"].update(
                group="stock-package-${{ github.ref }}"),
            "runs are never cancelled": lambda d: d["concurrency"].update({"cancel-in-progress": False}),
            # other jobs
            "the build job may sign": lambda d: d["jobs"]["quickstart-major"].update(
                permissions={"id-token": "write", "attestations": "write"}),
            "the build job signs": lambda d: d["jobs"]["quickstart-major"]["steps"].append(
                {"uses": "actions/attest@v4"}),
            "the build job verifies": lambda d: d["jobs"]["quickstart-major"]["steps"].append(
                {"run": "gh attestation verify x --repo y"}),
            "verify-artifacts may fail quietly": lambda d: d["jobs"]["verify-artifacts"].update(
                {"continue-on-error": True}),
            "a verify-artifacts step may fail quietly": lambda d: d["jobs"]["verify-artifacts"]["steps"][2].update(
                {"continue-on-error": True}),
            "a verify-artifacts step is skipped": lambda d: d["jobs"]["verify-artifacts"]["steps"][2].update(
                {"if": False}),
            "verify-artifacts without its checksums": lambda d: d["jobs"]["verify-artifacts"]["steps"][2].update(
                run="ls"),
            "verify-artifacts beside the build": lambda d: d["jobs"]["verify-artifacts"].update(needs=["majors"]),
            "quickstart waits for attest": lambda d: d["jobs"]["quickstart"]["needs"].append("attest"),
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
            "the refusals are gone": lambda d: d["jobs"][V]["steps"].__delitem__(slice(2, None)),
            "a refusal for any reason": lambda d: rerun(d, V, "Another commit is refused",
                                                        "grep -q 'expected SourceRepositoryDigest to be'", "true"),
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
        self.assertGreater(len(cases), 70)
        for name, change in cases.items():
            with self.subTest(name):
                self.assertNotEqual(broken(change), [], name + " was not caught")

    def test_a_breakage_carried_into_the_copy_is_still_named(self):
        # someone changes the job and the copy together: the rules that do
        # not rest on the copy still name these
        def both(change):
            doc = copy.deepcopy(load())
            change(doc)
            saved = copy.deepcopy((ATTEST, VERIFY_ATTESTATIONS))
            try:
                ATTEST.clear(); ATTEST.update(copy.deepcopy(doc["jobs"]["attest"]))
                VERIFY_ATTESTATIONS.clear(); VERIFY_ATTESTATIONS.update(copy.deepcopy(doc["jobs"]["verify-attestations"]))
                return problems(doc)
            finally:
                ATTEST.clear(); ATTEST.update(saved[0])
                VERIFY_ATTESTATIONS.clear(); VERIFY_ATTESTATIONS.update(saved[1])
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
        }
        for name, change in cases.items():
            with self.subTest(name):
                self.assertNotEqual(both(change), [], name + " was not caught")


if __name__ == "__main__":
    unittest.main()
