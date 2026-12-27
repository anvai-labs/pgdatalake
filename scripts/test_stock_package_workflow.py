#!/usr/bin/env python3
"""Only a manual run of the package workflow can sign an attestation.

The attest path of .github/workflows/stock-package.yml cannot run on a pull
request, so no pull request's checks exercise it. What can be checked without
running it is the shape that keeps it where it belongs: which events start
the workflow, which jobs hold the permissions that sign, what those jobs wait
for and what the verification pins. problems() reads that shape; the tests
run it on the committed file and on copies broken one way each, so a rule
that stopped catching its breakage fails here.
"""
import copy
import os
import re
import unittest

import yaml

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKFLOW = os.path.join(ROOT, ".github/workflows/stock-package.yml")

GUARD = "github.event_name == 'workflow_dispatch' && inputs.attest == true"
ATTEST_PERMISSIONS = {"contents": "read", "id-token": "write", "attestations": "write"}
VERIFY_PERMISSIONS = {"contents": "read", "attestations": "read"}
PINS = ("--repo \"$GITHUB_REPOSITORY\"", "--signer-workflow \"$SIGNER\"",
        "--source-ref \"$GITHUB_REF\"", "--source-digest \"$GITHUB_SHA\"",
        "--deny-self-hosted-runners")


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
    """Every way the workflow could sign where it must not, as sentences."""
    out = []
    events = doc.get("on")
    if not isinstance(events, dict) or set(events) != {"pull_request", "workflow_dispatch"}:
        out.append("the workflow starts on something other than pull_request and workflow_dispatch")
        return out
    inputs = (events["workflow_dispatch"] or {}).get("inputs") or {}
    attest_input = inputs.get("attest") or {}
    if attest_input.get("type") != "boolean" or attest_input.get("default") is not False:
        out.append("the input attest is not a boolean that defaults to false")
    if doc.get("permissions") != {"contents": "read"}:
        out.append("the workflow's own permissions are not contents: read alone")

    jobs = doc.get("jobs") or {}
    for name in ("attest", "verify-attestations", "verify-artifacts", "quickstart", "majors"):
        if name not in jobs:
            out.append("the job %s is missing" % name)
    if out:
        return out

    for name, job in jobs.items():
        if name in ("attest", "verify-attestations"):
            continue
        if "permissions" in job:
            out.append("the job %s sets permissions of its own" % name)
        for step in job.get("steps", []):
            if "attest" in str(step.get("uses", "")):
                out.append("the job %s uses an attest action" % name)
            if "gh attestation" in str(step.get("run", "")):
                out.append("the job %s calls gh attestation" % name)

    attest, verify = jobs["attest"], jobs["verify-attestations"]
    if attest.get("permissions") != ATTEST_PERMISSIONS:
        out.append("attest does not hold exactly contents: read, id-token: write, attestations: write")
    if verify.get("permissions") != VERIFY_PERMISSIONS:
        out.append("verify-attestations does not hold exactly contents: read, attestations: read")
    for name in ("attest", "verify-attestations"):
        if jobs[name].get("if") != GUARD:
            out.append("%s is not limited to a manual run with the input set" % name)
    if "verify-artifacts" not in needs(attest) or "majors" not in needs(attest):
        out.append("attest does not wait for majors and verify-artifacts")
    if "attest" not in needs(verify):
        out.append("verify-attestations does not wait for attest")
    for name in ("attest", "verify-attestations"):
        if jobs[name].get("strategy", {}).get("matrix", {}).get("major") != \
                "${{ fromJSON(needs.majors.outputs.list) }}":
            out.append("%s does not run for the majors of the one list" % name)
        if "continue-on-error" in jobs[name] or any(
                "continue-on-error" in s for s in jobs[name].get("steps", [])):
            out.append("%s may fail without failing the run" % name)

    # the signing job signs what the run kept and executes nothing of the checkout
    signing = [s for s in attest.get("steps", []) if "attest" in str(s.get("uses", ""))]
    if len(signing) != 1 or not re.fullmatch(r"actions/attest@[0-9a-f]{40}", signing[0]["uses"]):
        out.append("attest does not use actions/attest once, pinned by commit")
    elif "/package/dist/" not in str(signing[0].get("with", {}).get("subject-path", "")):
        out.append("attest does not sign the files of the downloaded package")
    for step in attest.get("steps", []):
        uses = str(step.get("uses", ""))
        if uses.startswith("actions/checkout") or "scripts/" in str(step.get("run", "")):
            out.append("attest checks out or runs the repository's code")
    downloads = [s for s in attest.get("steps", []) if str(s.get("uses", "")).startswith("actions/download-artifact@")]
    if len(downloads) != 1 or downloads[0].get("with", {}).get("name") != "stock-package-pg${{ matrix.major }}":
        out.append("attest does not download this major's run artifact")
    if not any("sha256sum -c --strict SHA256SUMS" in str(s.get("run", "")) for s in attest.get("steps", [])):
        out.append("attest does not check the files against SHA256SUMS before it signs")

    # the verification names the signer, the ref and the commit
    if verify.get("env", {}).get("SIGNER") != "${{ github.repository }}/.github/workflows/stock-package.yml":
        out.append("verify-attestations does not name this workflow file as the signer")
    runs = [str(s.get("run", "")) for s in verify.get("steps", [])]
    positive = [r for r in runs if all(pin in r for pin in PINS)]
    if len(positive) != 1:
        out.append("verify-attestations has no step that pins repository, signer, ref, commit and runner")
    else:
        for name in ("*.tar.gz", "*-source.zip", "SHA256SUMS"):
            if name not in positive[0]:
                out.append("verify-attestations does not verify %s" % name)
        if "exit 1" not in positive[0]:
            out.append("verify-attestations does not fail when a file has no attestation")

    # a pull request's quickstart check does not wait for jobs it never runs
    quick = jobs["quickstart"]
    if set(needs(quick)) & {"attest", "verify-attestations"}:
        out.append("the quickstart check waits for the attest jobs")
    return out


def broken(change):
    doc = copy.deepcopy(load())
    change(doc)
    return problems(doc)


class Workflow(unittest.TestCase):
    def test_the_committed_workflow_has_no_problem(self):
        self.assertEqual(problems(load()), [])

    def test_each_breakage_is_named(self):
        def job(name):
            return lambda d: d["jobs"][name]
        cases = {
            "a tag starts it": lambda d: d["on"].update(push={"tags": ["v*"]}),
            "pull_request_target starts it": lambda d: d["on"].update(pull_request_target={}),
            "the input defaults to true": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(default=True),
            "the input is a string": lambda d: d["on"]["workflow_dispatch"]["inputs"]["attest"].update(type="string"),
            "the workflow may write": lambda d: d["permissions"].update({"id-token": "write"}),
            "the build job may sign": lambda d: d["jobs"]["quickstart-major"].update(
                permissions={"id-token": "write", "attestations": "write"}),
            "the build job signs": lambda d: d["jobs"]["quickstart-major"]["steps"].append(
                {"uses": "actions/attest@v4"}),
            "attest by input alone": lambda d: d["jobs"]["attest"].update({"if": "inputs.attest == true"}),
            "attest by event alone": lambda d: d["jobs"]["attest"].update(
                {"if": "github.event_name == 'workflow_dispatch'"}),
            "attest has no condition": lambda d: d["jobs"]["attest"].pop("if"),
            "attest on always()": lambda d: d["jobs"]["attest"].update({"if": "always() && " + GUARD}),
            "verify has no condition": lambda d: d["jobs"]["verify-attestations"].pop("if"),
            "attest may write contents": lambda d: d["jobs"]["attest"]["permissions"].update(contents="write"),
            "attest may write packages": lambda d: d["jobs"]["attest"]["permissions"].update(packages="write"),
            "verify may sign": lambda d: d["jobs"]["verify-attestations"]["permissions"].update({"id-token": "write"}),
            "attest before verify-artifacts": lambda d: d["jobs"]["attest"].update(needs=["majors"]),
            "verify beside attest": lambda d: d["jobs"]["verify-attestations"].update(needs=["majors"]),
            "attest for one major": lambda d: d["jobs"]["attest"]["strategy"]["matrix"].update(major=[19]),
            "verify for one major": lambda d: d["jobs"]["verify-attestations"]["strategy"]["matrix"].update(major=[19]),
            "attest may fail quietly": lambda d: d["jobs"]["attest"].update({"continue-on-error": True}),
            "a verify step may fail quietly": lambda d: d["jobs"]["verify-attestations"]["steps"][1].update(
                {"continue-on-error": True}),
            "the action by tag": lambda d: [s.update(uses="actions/attest@v4")
                                           for s in d["jobs"]["attest"]["steps"] if "attest" in s.get("uses", "")],
            "attest checks out": lambda d: d["jobs"]["attest"]["steps"].insert(0, {"uses": "actions/checkout@v4"}),
            "attest runs a script": lambda d: d["jobs"]["attest"]["steps"].insert(
                1, {"run": "sh scripts/stock_package.sh majors"}),
            "attest signs the workspace": lambda d: [s["with"].update({"subject-path": "**/*"})
                                                    for s in d["jobs"]["attest"]["steps"] if "attest" in s.get("uses", "")],
            "attest downloads every artifact": lambda d: [s["with"].pop("name")
                                                         for s in d["jobs"]["attest"]["steps"]
                                                         if s.get("uses", "").startswith("actions/download-artifact@")],
            "attest skips the checksums": lambda d: [s.update(run="ls") for s in d["jobs"]["attest"]["steps"]
                                                    if "sha256sum -c" in s.get("run", "")],
            "another signer": lambda d: d["jobs"]["verify-attestations"]["env"].update(
                SIGNER="${{ github.repository }}/.github/workflows/datalake-ci.yml"),
            "quickstart waits for attest": lambda d: d["jobs"]["quickstart"]["needs"].append("attest"),
        }
        for pin in PINS:
            cases["verify without " + pin.split()[0]] = (lambda p: lambda d: [
                s.update(run=s["run"].replace(p, "")) for s in d["jobs"]["verify-attestations"]["steps"]
                if "run" in s])(pin)
        for name in ("*.tar.gz", "*-source.zip", "SHA256SUMS"):
            cases["verify skips " + name] = (lambda n: lambda d: d["jobs"]["verify-attestations"]["steps"][1].update(
                run=d["jobs"]["verify-attestations"]["steps"][1]["run"].replace(n, "nothing")))(name)
        self.assertGreater(len(cases), 30)
        for name, change in cases.items():
            with self.subTest(name):
                self.assertNotEqual(broken(change), [], name + " was not caught")


if __name__ == "__main__":
    unittest.main()
