#!/usr/bin/env python3
"""Run every test program that a checker, fixture or evidence record names, and write one result file each.

    python3 scripts/run-named-evidence.py --out DIR --final

For each named program (scripts/lib/named_evidence.py finds them; a program set aside as not-evidence in
the exceptions file is left out) this builds the program, takes the binary's own listing of its tests,
runs it once with libtest's --logfile, and writes DIR/<crate>--<program>.tsv:

    # crate--program commit <40 hex> tree <40 hex> listed <N> command <the command that ran>
    name<TAB>pass|fail|ignored        one line per listed test

A listed test without a line in libtest's file (the program crashed or ran out of time) is written as
fail. Nothing is taken from the printed output, which the tests' own output can split.

The run refuses to start when a tracked file differs from the commit, and fails when the commit changed
while it ran. Each --before-final command (for example a gate check that writes the dedicated log of an
ignored test) runs after the programs; any exit but 0 fails the run, "not run" included. With --final
the run ends with scripts/check-named-evidence-ran.py --final on DIR and exits with its result.

--only crate--program (may repeat) runs a part, for machines that share the work; the final check is
then made once over all the directories:  check-named-evidence-ran.py --final --results A --results B.
--list prints the commands and runs nothing.
"""
import argparse
import json
import os
import shlex
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from lib import named_evidence  # noqa: E402

# The features of the confirming run, per crate. A crate not listed is built without features.
FEATURES = {
    "connect-server": "test-support,fault-injection",
    "connect-store": "test-support",
    "connect-durable": "test-support",
    "connect-service": "test-support",
}
# Programs that need more than the default main-thread stack.
ENVIRONMENT = {("connect-server", "gate6_canonical_runtime"): {"RUST_MIN_STACK": "67108864"}}


def command(crate, program, threads):
    features = ["--features", FEATURES[crate]] if crate in FEATURES else []
    return ["cargo", "test", "--locked", "--offline", "--no-fail-fast", "-p", crate, *features, "--test", program,
            "--", f"--test-threads={threads}"]


def result_file(crate, program, commit, tree, listed, states, ran):
    """The text of one result file. `states` is what libtest's file said; a listed test it does not
    hold did not finish and is a failure."""
    lines = [f"# {crate}--{program} commit {commit} tree {tree} listed {len(listed)} command {ran}"]
    lines += [f"{name}\t{states.get(name, 'fail')}" for name in listed]
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", help="directory for the result files and logs")
    parser.add_argument("--repo", default=ROOT)
    parser.add_argument("--exceptions", default=os.path.join(ROOT, "scripts", "fixtures", "named-evidence-exceptions.tsv"))
    parser.add_argument("--only", action="append", default=[], help="crate--program; may repeat")
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--time-limit", type=int, default=3600, help="seconds per program")
    parser.add_argument("--before-final", action="append", default=[], help="a command that must exit 0; may repeat")
    parser.add_argument("--final", action="store_true", help="end with check-named-evidence-ran.py --final")
    parser.add_argument("--list", action="store_true", help="print the commands and run nothing")
    args = parser.parse_args()

    def git(*what):
        return subprocess.run(["git", "-C", args.repo, *what], check=True, capture_output=True, text=True).stdout.strip()

    exceptions = named_evidence.read_exceptions(args.exceptions)
    present = set(named_evidence.programs(args.repo))
    named_programs, named_tests, _ = named_evidence.named(args.repo, {})
    wanted = sorted(key for key in (set(named_programs) | {key for key, _ in named_tests}) & present
                    if exceptions.get(key + ("*",), ("",))[0] != "not-evidence")
    if args.only:
        unknown = set(args.only) - {f"{crate}--{program}" for crate, program in wanted}
        if unknown:
            parser.error("not a named program: " + ", ".join(sorted(unknown)))
        wanted = [key for key in wanted if f"{key[0]}--{key[1]}" in args.only]
    if args.list:
        for crate, program in wanted:
            print(" ".join([f"{k}={v}" for k, v in ENVIRONMENT.get((crate, program), {}).items()] + [shlex.join(command(crate, program, args.threads))]))
        return 0
    if not args.out:
        parser.error("--out is required")
    changed = git("status", "--porcelain", "--untracked-files=no")
    if changed:
        print(f"REFUSED: {len(changed.splitlines())} tracked files differ from the commit; results would belong to no commit")
        return 1
    commit, tree = git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
    os.makedirs(os.path.join(args.out, "logs"), exist_ok=True)
    bad = 0
    for crate, program in wanted:
        name = f"{crate}--{program}"
        run = command(crate, program, args.threads)
        env = dict(os.environ, **ENVIRONMENT.get((crate, program), {}))
        build = run[:run.index("--")] + ["--no-run", "--message-format=json"]
        with open(os.path.join(args.out, "logs", name + ".build.log"), "w") as log:
            built = subprocess.run(build, cwd=args.repo, env=env, stdout=subprocess.PIPE, stderr=log, text=True)
        binary = None
        for line in built.stdout.splitlines():
            try:
                message = json.loads(line)
            except ValueError:
                continue
            if message.get("reason") == "compiler-artifact" and message.get("executable") \
                    and message["target"]["name"] == program and "test" in message["target"]["kind"]:
                binary = message["executable"]
        if built.returncode or not binary:
            print(f"NOT BUILT\t{name}\tno result file is written; the check reads the program as missing")
            bad += 1
            continue
        listing = subprocess.run([binary, "--list", "--format=terse", "--include-ignored"], cwd=args.repo, env=env,
                                 capture_output=True, text=True, check=True).stdout
        listed = [line[:-len(": test")] for line in listing.splitlines() if line.endswith(": test")]
        with tempfile.TemporaryDirectory() as scratch:
            results = os.path.join(scratch, "libtest.log")
            with open(os.path.join(args.out, "logs", name + ".log"), "w") as log:
                log.write(f"# {name} commit {commit} tree {tree}\n")
                log.flush()
                try:
                    code = subprocess.run(run + ["--logfile", results], cwd=args.repo, env=env, stdout=log,
                                          stderr=subprocess.STDOUT, timeout=args.time_limit).returncode
                except subprocess.TimeoutExpired:
                    code = "time limit"
            states = named_evidence.read_run_log(named_evidence._read(results)) if os.path.isfile(results) else {}
        text = result_file(crate, program, commit, tree, listed, states, shlex.join(run))
        with open(os.path.join(args.out, name + ".tsv"), "w") as handle:
            handle.write(text)
        counts = {state: sum(1 for test in listed if states.get(test, "fail") == state) for state in named_evidence.STATES}
        print(f"RAN\t{name}\texit {code}\t" + "\t".join(f"{counts[state]} {state}" for state in named_evidence.STATES), flush=True)
        bad += bool(counts["fail"]) or code != 0
    for extra in args.before_final:
        code = subprocess.run(extra, shell=True, cwd=args.repo).returncode
        print(f"BEFORE THE FINAL CHECK\texit {code}\t{extra}", flush=True)
        bad += code != 0
    if (git("rev-parse", "HEAD"), git("status", "--porcelain", "--untracked-files=no")) != (commit, ""):
        print("FAIL: the commit or a tracked file changed while the programs ran")
        return 1
    if args.final:
        check = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "check-named-evidence-ran.py"), "--repo", args.repo,
                                "--results", args.out, "--exceptions", args.exceptions, "--final", "--quiet"]).returncode
        if bad and not check:
            print("FAIL: a program was red, was not built, or a command before the final check did not exit 0")
        return 1 if check or bad else 0
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
