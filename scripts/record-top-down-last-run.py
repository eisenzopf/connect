#!/usr/bin/env python3
"""Write into the orchestration ledger which bound tests the confirming run did not execute.

    python3 scripts/record-top-down-last-run.py --results DIR [--results DIR ...] [--log FILE ...] [--write]

Each test binding of docs/developer/connect-orchestration-state-machine-plan.json names a test. This
script reads the result files that scripts/run-named-evidence.py wrote for the checked-out commit and
- removes a `last_run` sentence beginning "Not run" from a binding whose test PASSED in them,
- gives every other cargo binding the sentence "Not run since the migration. ..." (a sentence already
  there, which may say more, is kept).
The master table then shows "Bound, not run since the migration" for exactly the rows whose test did not
pass in this run (scripts/check-top-down-validation.py reads `last_run`).

Result files are read as the final check reads them: for this commit and tree, whole listing, and agreeing
with the file libtest itself wrote. A file that fails this is named and not used.

node and unittest bindings have no result files. With --log FILE (may repeat) a binding of those kinds is
cleared when a log that names this commit and tree in full holds the test's own passing line
("✔ NAME" or "ok N - NAME" for node; "NAME (...) ... ok" for unittest -v). Without such a line it keeps or
gets the sentence. Checker scripts (python3 scripts/check-*.py) run with every contract pass and are left
alone.

Without --write nothing is changed and the lines say what would change. Exit 1 when a result file was
refused. The ledger is a reviewed source: the change this script makes is read by both validators.
"""
import argparse
import json
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from lib import named_evidence  # noqa: E402

LEDGER = "docs/developer/connect-orchestration-state-machine-plan.json"
SENTENCE = ("Not run since the migration. The confirming run on {} did not execute this test or it did not pass there. "
            "This row is a binding, not a passed proof.")


def passed(binding, results, logs):
    """True, False, or None for a binding this script does not judge."""
    command, selector = binding["command"], binding["selector"]
    if command.startswith("cargo test"):
        crate = re.search(r'-p (\S+)', command)
        program = re.search(r'--test (\S+)', command)
        function = re.search(r'fn (\w+)', selector)
        if "--manifest-path" in command or not crate or not function:
            return False
        tests = results.get((crate.group(1), program.group(1) if program else "lib"), {})
        hits = [state for test, state in tests.items() if test.split("::")[-1] == function.group(1)]
        return bool(hits) and all(state == "pass" for state in hits)
    if command.startswith("node "):
        name = re.search(r"--test-name-pattern '\^(.*?)\$?' ", command)
        if not name:
            return False
        name = re.escape(name.group(1).replace("\\", ""))
        return any(re.search(rf'^\s*(?:✔|ok \d+ -) {name}(?: \(|\s*$)', text, re.M) for text in logs)
    if "unittest" in command:
        function = re.search(r'def (\w+)', selector)
        return bool(function) and any(re.search(rf'^{function.group(1)} \(.*\) \.\.\. ok\s*$', text, re.M) for text in logs)
    return None


def record(ledger, results, logs, commit):
    """Changes the ledger in place; returns the lines to print."""
    lines = []
    for requirement in ledger["verification"]["requirements"]:
        for case in requirement["test_cases"]:
            binding = case["binding"]
            if not binding:
                continue
            ran, had = passed(binding, results, logs), binding.get("last_run", "")
            if ran is None:
                lines.append(f"LEFT ALONE\t{case['id']}\tchecker script")
            elif ran and had.startswith("Not run"):
                del binding["last_run"]
                lines.append(f"CLEARED\t{case['id']}\tpassed in this run")
            elif ran:
                lines.append(f"PASSED\t{case['id']}")
            elif had.startswith("Not run"):
                lines.append(f"KEPT\t{case['id']}\tnot passed in this run")
            else:
                binding["last_run"] = SENTENCE.format(commit[:9])
                lines.append(f"SET\t{case['id']}\tnot passed in this run")
    return lines


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--results", action="append", default=[], required=True)
    parser.add_argument("--log", action="append", default=[], help="a node or unittest log of this commit; may repeat")
    parser.add_argument("--repo", default=ROOT)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()

    def git(*what):
        return subprocess.run(["git", "-C", args.repo, *what], check=True, capture_output=True, text=True).stdout.strip()

    commit, tree = git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
    problems = []
    results = named_evidence.read_results(args.results, commit, tree, int(git("show", "-s", "--format=%ct", commit)), problems, with_logs=True)
    logs = []
    for path in args.log:
        text = named_evidence._read(path)
        if commit in text and tree in text:
            logs.append(text)
        else:
            problems.append(f"LOG DOES NOT NAME THIS COMMIT AND TREE\t{path}")
    path = os.path.join(args.repo, LEDGER)
    with open(path) as handle:
        ledger = json.load(handle)
    lines = record(ledger, results, logs, commit)
    for line in problems + lines:
        print(line)
    count = {word: sum(1 for line in lines if line.startswith(word + "\t") or line == word) for word in ("PASSED", "CLEARED", "KEPT", "SET", "LEFT ALONE")}
    print("; ".join(f"{count[word]} {word.lower()}" for word in count) + ("" if args.write else "; nothing written (no --write)"))
    if args.write and not problems:
        with open(path, "w") as handle:
            handle.write(json.dumps(ledger, indent=2, ensure_ascii=False) + "\n")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
