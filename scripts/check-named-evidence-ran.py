#!/usr/bin/env python3
"""Fail when a test that is named as evidence did not run, or is red.

  check-named-evidence-ran.py --results DIR [--results DIR ...] [--final] [--exceptions FILE]
                              [--log-root DIR] [--commit HASH --tree HASH] [--quiet]
  check-named-evidence-ran.py --list-naming [--results DIR ...]

The other checkers confirm that a test is NAMED by an inventory, a fixture, a checker or a top-down row.
This one reads the result files of a run and prints one line for every named program and every named
test. A result file is written by the runner, one per test program, from the binary's own listing:

    # crate--program commit <hash> tree <hash> listed <N> command <the command that ran>
    <test name><TAB>pass | fail | ignored        (N lines, every test the binary lists)

It exits 1 when

  - a result file is for another commit or tree than the one checked (default: HEAD of this checkout),
    does not hold as many tests as the binary listed, names no crate or no command, or is older than
    the commit;
  - a named program has no result file, or ran no test;
  - any test of a named program failed or was ignored, without an exception;
  - a name on one of the exact lists that the checkers build (the replacement schedule, the cases of
    the final-system inventory) is not in its binary's listing, or matches several tests;
  - a naming file names a test file that does not exist, or a test that no result file lists;
  - an exception no longer fits (the test passes, or the exception names nothing).

What names a test: a command, a status or a test name in a naming file (--list-naming prints them all).
A file path in an inventory under docs/evidence/ is a list of inputs and names nothing; --list-naming
shows, per inventory, how many programs it mentions only that way.

The only way past a failing line is a line in the committed exceptions file (default
scripts/fixtures/named-evidence-exceptions.tsv): crate, program, test or *, kind, reason, owner,
tracked at, signed by.
  not-evidence        a whole program only (*); signed by both validators.
  known-red           one test, never *; tracked at = where the repair is followed.
  ignored-by-design   one test, never *; tracked at = the dedicated log of the run in which it does run.
  ignored-not-evidence  one test, never *, marked #[ignore] and named by no naming file; reason = why it is
                      not run here (load, soak, carrier, provider, hardware); tracked at = file:line of the
                      #[ignore]. On a test that is named as evidence this kind fails.
An ignored test of a required program with no line fails. --draft-ignored prints, for the result files
given, the ignored-not-evidence lines a reviewer could add (reason and place from the sources); it
writes nothing and judges nothing.
Reviewers read that file; no run writes it and this script never does.

--final is for the confirming run: a known-red test FAILS; the dedicated log of an ignored-by-design
test (under --log-root, default the checkout) must name this commit and tree in full and hold that
test's own passing line; and, when the commit is taken from the checkout, no file may differ from it or
be untracked and not ignored; and each result file must agree with the file libtest itself wrote
(logs/<crate>--<program>.libtest.log beside it), whose sha256 its first line carries. scripts/run-named-evidence.py writes the result files and ends with this call. Without --final the last lines count the
exceptions by kind, so that a green result can never be read as "no red evidence".

This script runs no test and builds nothing.
"""
import argparse
import collections
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from lib import cloud_machines, named_evidence, program_parts, single_guest, single_guest_scope
from lib.judging_run import refuse_recording

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--results", action="append", default=[], help="directory of result files; may repeat")
    parser.add_argument("--exceptions", default=os.path.join(ROOT, "scripts", "fixtures", "named-evidence-exceptions.tsv"))
    parser.add_argument("--repo", default=ROOT)
    parser.add_argument("--single-guest", action="store_true", help="check one complete local Ubuntu 24.04 ARM64 run")
    parser.add_argument("--final", action="store_true", help="the confirming run: known-red fails, each dedicated log must show its test passing on this commit, the tree must be clean")
    parser.add_argument("--log-root", help="where the dedicated logs of ignored-by-design tests are looked for")
    parser.add_argument("--commit", help="the commit the results must carry; default HEAD of --repo")
    parser.add_argument("--tree", help="the tree the results must carry; default the tree of HEAD")
    parser.add_argument("--quiet", action="store_true", help="print only the failing lines")
    parser.add_argument("--draft-ignored", action="store_true", help="print candidate ignored-not-evidence lines, then stop")
    parser.add_argument("--list-naming", action="store_true", help="print the naming files and what each names, then stop")
    args = parser.parse_args()
    if args.single_guest:
        single_guest.require_exceptions(args.repo, args.exceptions)
        if (args.log_root is not None or os.path.realpath(args.repo) != os.path.realpath(ROOT)
                or "CONNECT_NAMED_GUEST_LOG_ROOT" in os.environ):
            parser.error("--single-guest cannot override the checkout or log root")
    if args.single_guest and (not args.final or len(args.results) != 1 or args.list_naming or args.draft_ignored or args.commit or args.tree):
        parser.error("--single-guest requires --final on the current checkout with exactly one --results folder")
    if bool(args.commit) != bool(args.tree):
        parser.error("give --commit and --tree together")
    if args.final:
        refuse_recording(stream=sys.stderr)

    def git(*what):
        return subprocess.run(["git", "-C", args.repo, *what], check=True, capture_output=True, text=True).stdout.strip()

    if args.list_naming:
        for line in named_evidence.naming_report(args.repo, named_evidence.read_results(args.results)):
            print(line)
        return 0
    if not args.results:
        parser.error("--results is required")
    if args.draft_ignored:
        for line in named_evidence.draft_ignored(args.repo, named_evidence.read_results(args.results),
                                                 named_evidence.read_exceptions(args.exceptions)):
            print(line)
        return 0
    commit, tree = args.commit or git("rev-parse", "HEAD"), args.tree or git("rev-parse", "HEAD^{tree}")
    made = int(git("show", "-s", "--format=%ct", commit))
    problems = []
    if args.final and not args.commit:
        changed = git("status", "--porcelain")
        if changed:
            problems.append(f"TREE NOT CLEAN\t{len(changed.splitlines())} files differ from {commit} or are untracked and not ignored\tthe final run reads a committed tree only")
    # The committed assignment binds the final run, however many directories it reads.
    assigned = named_evidence.places(args.repo) if args.final else None
    exceptions = named_evidence.read_exceptions(args.exceptions)
    if args.single_guest:
        if not assigned:
            parser.error("--single-guest requires the complete committed assignment")
        assigned, args.log_root = single_guest.verify(args.results[0], assigned, exceptions, commit, tree)
        print("Checking one local Ubuntu 24.04 Linux aarch64 guest run")
        for notice in single_guest_scope.notices():
            print(notice)
    elif args.final and any(os.path.exists(os.path.join(folder, single_guest.RECEIPT)) for folder in args.results):
        parser.error("single-guest results cannot be used in a split run")
    if args.final and len(args.results) > 1 and assigned is None:
        problems.append(f"PLACES MISSING\t{named_evidence.PLACES}\tresults from more than one directory need the committed assignment")
    divisions, repeated = program_parts.read(args.repo), []
    if args.final and assigned and not args.single_guest:
        wrong = cloud_machines.assignment_problem(assigned, divisions, cloud_machines.part_places(args.repo))
        if wrong:
            problems.append(f"PLACES AND PARTS DISAGREE\t{wrong}")
    if args.final:
        for directory in args.results:
            problems += [f"A TEST SAID NOT CHECKED\t{directory}\t{log}\tits program belongs in a place where the test can check"
                         for log in cloud_machines.not_checked(directory)]
    results = named_evidence.read_results(args.results, commit, tree, made, problems, with_logs=args.final, assigned=assigned,
                                          parts=divisions, repo=args.repo if args.final and not args.single_guest else None,
                                          notices=repeated)
    def run_output(crate, program):
        """What the program printed in this run: logs/<crate>--<program>.log, or its parts' logs, beside the results."""
        found = []
        for folder in args.results:
            logs = os.path.join(folder, "logs")
            for name in sorted(os.listdir(logs)) if os.path.isdir(logs) else ():
                if (name == f"{crate}--{program}.log" or (name.startswith(f"{crate}--{program}.") and name.endswith(".log")
                                                          and not name.endswith((".libtest.log", ".build.log")))):
                    with open(os.path.join(logs, name), errors="replace") as handle:
                        found.append(handle.read())
        return "\n".join(found)

    lines, failures, programs, tests = named_evidence.judge(
        args.repo, results, exceptions, problems=problems, final=args.final, log_root=args.log_root,
        commit=commit, tree=tree, single_guest=args.single_guest, run_output=run_output)
    notes, missing = named_evidence.run_notes(args.repo)
    notes = repeated + notes  # every repeat of a timed test is in the record, also when it prints only failures
    lines += notes + missing
    failures += missing
    for line in (failures if args.quiet else lines):
        print(line)
    for line in (notes if args.quiet else []):  # the record carries the notes also when it prints only failures
        print(line)
    print(f"checked against commit {commit} tree {tree}{' (final)' if args.final else ''}")
    print(f"named programs: {programs}; named tests: {tests}; failing lines: {len(failures)}")
    kinds = collections.Counter(value[0] for value in exceptions.values())
    print("exceptions: " + "; ".join(f"{kinds[kind]} {kind}" for kind in named_evidence.KINDS))
    weak = sorted({line.split("\t")[1] for line in lines if line.startswith("CHECKER NOT EVIDENCE\t")})
    for line in ([] if not args.quiet else [line for line in lines if line.startswith("CHECKER NOT EVIDENCE\t")]):
        print(line)
    if weak:
        print(f"CHECKER SCRIPTS that name a program not run since the migration: {len(weak)}. Their results are not evidence "
              "for those programs: " + ", ".join(weak))
    out = [key for key, value in exceptions.items() if value[0] == "not-run-since-migration"]
    print(f"NOT RUN since the migration, by signed lines: {sum(1 for key in out if key[2] == '*')} whole programs and "
          f"{sum(1 for key in out if key[2] != '*')} single tests. They are not evidence of anything; "
          f"{named_evidence.NOT_RUN_WORDS}.")
    if failures:
        print("FAIL: named evidence is missing, red or not run")
        return 1
    if kinds["known-red"]:
        print(f"PASS WITH {kinds['known-red']} KNOWN-RED TESTS: this is not the final run; --final fails on them")
    elif args.single_guest:
        print("PASS: Linux guest evidence only. The macOS profile and two Keychain cases were not run.")
    else:
        print("PASS: every named program has a result file and every test in it passed or has a committed exception")
    return 0


if __name__ == "__main__":
    sys.exit(main())
