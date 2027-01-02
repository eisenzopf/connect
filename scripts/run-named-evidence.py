#!/usr/bin/env python3
"""Run every test program that a checker, fixture or evidence record names, and write one result file each.

    python3 scripts/run-named-evidence.py --out DIR --final

For each named program (scripts/lib/named_evidence.py finds them; a program set aside as not-evidence in
the exceptions file is left out, and so is a program that a signed
not-run-since-migration line takes out as a whole: it is neither built nor run, and is printed as not run) this builds the program, takes the binary's own listing of its tests,
runs it once with libtest's --logfile, and writes DIR/<crate>--<program>.tsv:

    # crate--program commit <40 hex> tree <40 hex> listed <N> results <sha256> switch-unset CONNECT_TEST_RECORDS_SILENCE command <the command>
    name<TAB>pass|fail|ignored        one line per listed test

A listed test without a line in libtest's file (the program crashed or ran out of time) is written as
fail. Nothing is taken from the printed output, which the tests' own output can split. libtest's file
is kept as DIR/logs/<crate>--<program>.libtest.log and its sha256 goes into the first line; the final
check compares every state with it. (The pinned toolchain prints that --logfile is deprecated; it works.
Should a later toolchain drop it, every test reads fail and the run is red, never green.)

A crate's unit tests are program "lib": each crate with a named unit test gets one --lib run. A rerun
replaces the program's result file and its three logs (build, run, libtest's file) under DIR/logs; nothing is appended.

The run refuses to start when a file differs from the commit or is untracked and not ignored (keep DIR
under an ignored folder such as .local/), and fails when that changed while it ran. Each --before-final command (for example a gate check that writes the dedicated log of an
ignored test) runs after the programs; any exit but 0 fails the run, "not run" included. With --final
the run ends with scripts/check-named-evidence-ran.py --final on DIR and exits with its result.

A program is red when a test of it fails, except when every red test has a signed
not-run-since-migration line and libtest itself ended the program (exit 101, every listed test in its
file). Only the final check can say that those lines are valid, so without --final such a run exits 1.

--only crate--program (may repeat) runs a part, for machines that share the work; the final check is
then made once over all the directories:  check-named-evidence-ran.py --final --results A --results B.
--list prints the commands and runs nothing.

--place NAME runs the programs that scripts/fixtures/confirming-run-places.tsv gives to NAME (two Linux
machines share the last step; the file is committed before the run). Each result file says "place NAME arch
<machine>". The final check, made once over both directories, refuses a result that is not from its
program's place and stops on a second result file for one program; a red program is never moved.

--single-guest runs every assigned program on one local Ubuntu 24.04 ARM64 guest, in a fresh
folder with the exact --before-final command in confirming-run-commands.txt. The incoming-call
address and the verified AV fixture directory and ffmpeg must be available on the guest. No --place
or --only. Use --final or check the same folder with --single-guest --final.
"""
import argparse
import hashlib
import json
import os
import platform
import shlex
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from lib import guest_dedicated, named_evidence, single_guest  # noqa: E402
from lib.judging_run import refuse_recording  # noqa: E402

# The features each crate's tests are built with. A crate not listed is built without features. For
# every crate this holds each feature that a test command bound in the orchestration ledger asks for
# (scripts/tests/test_named_evidence.py compares), so that no bound test is compiled out.
FEATURES = {
    "connect-client": "test-support",
    "connect-durable": "test-support",
    "connect-orchestration": "docs-validation",
    "connect-server": "test-support,fault-injection",
    "connect-service": "test-support,fault-injection",
    "connect-store": "test-support",
}
# Programs that cannot end within --time-limit when run one test at a time, with the seconds each may take
# instead ("crate--program<TAB>seconds<TAB>the measured time that asks for it"). The limit only ends a
# program that hangs; a program it ends is "time limit" and not passed, here as everywhere.
TIME_LIMITS = "scripts/fixtures/confirming-run-time-limits.tsv"


def time_limits(repo):
    limits = {}
    path = os.path.join(repo, TIME_LIMITS)
    if not os.path.isfile(path):
        return limits
    with open(path) as handle:
        for number, line in enumerate(handle, 1):
            if not line.strip() or line.startswith("#"):
                continue
            cols = line.rstrip("\n").split("\t")
            if len(cols) != 3 or not cols[1].isdigit() or not cols[2].strip() or cols[0] in limits:
                raise SystemExit(f"{path}:{number}: a line reads crate--program<TAB>seconds<TAB>measured time, once per program")
            limits[cols[0]] = int(cols[1])
    return limits


# Programs whose test threads need more than the default stack of 2 MiB in an unoptimised build.
ENVIRONMENT = {
    ("connect-installation-conformance", "orchestration_qualification"): {"RUST_MIN_STACK": "67108864"},
    ("connect-server", "gate6_canonical_runtime"): {"RUST_MIN_STACK": "67108864"},
    ("connect-server", "gate6_canonical_webtransport"): {"RUST_MIN_STACK": "67108864"},
}


def command(crate, program, threads):
    features = ["--features", FEATURES[crate]] if crate in FEATURES else []
    target = ["--lib"] if program == "lib" else ["--test", program]
    measurement = (crate, program) in named_evidence.RELEASE_MEASUREMENTS
    profile = ["--release"] if measurement else []
    output = ["--show-output"] if measurement else []
    return ["cargo", "test", "--locked", "--offline", "--no-fail-fast", *profile, "-p", crate, *features, *target,
            "--", *output, f"--test-threads={threads}"]


def result_file(crate, program, commit, tree, listed, states, ran, digest, place="one", guest_run=None, measurement_digest=None):
    """The text of one result file. `states` is what libtest's file said; a listed test it does not
    hold did not finish and is a failure."""
    location = single_guest.stamp(guest_run) if guest_run else f"place {place} arch {platform.machine()}"
    proof = f"measurement {measurement_digest} " if measurement_digest else ""
    lines = [f"# {crate}--{program} commit {commit} tree {tree} listed {len(listed)} results {digest} "
             f"{proof}{named_evidence.JUDGED} {location} command {ran}"]
    lines += [f"{name}\t{states.get(name, 'fail')}" for name in listed]
    return "\n".join(lines) + "\n"


def main():
    # Every result file says that its tests judged: the header is written only past this line.
    refuse_recording(stream=sys.stderr)
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", help="directory for the result files and logs")
    parser.add_argument("--repo", default=ROOT)
    parser.add_argument("--exceptions", default=os.path.join(ROOT, "scripts", "fixtures", "named-evidence-exceptions.tsv"))
    parser.add_argument("--only", action="append", default=[], help="crate--program; may repeat")
    parser.add_argument("--single-guest", action="store_true", help="run all assigned programs together on the local Ubuntu 24.04 ARM64 guest")
    parser.add_argument("--place", help="run only the programs that scripts/fixtures/confirming-run-places.tsv gives to this place")
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--time-limit", type=int, default=3600, help="seconds per program")
    parser.add_argument("--before-final", action="append", default=[], help="a command that must exit 0; may repeat")
    parser.add_argument("--final", action="store_true", help="end with check-named-evidence-ran.py --final")
    parser.add_argument("--list", action="store_true", help="print the commands and run nothing")
    args = parser.parse_args()
    if args.single_guest:
        single_guest.require_exceptions(args.repo, args.exceptions)
        if os.path.realpath(args.repo) != os.path.realpath(ROOT) or "CONNECT_NAMED_GUEST_LOG_ROOT" in os.environ:
            parser.error("--single-guest cannot override the checkout or log root")
        if (not args.list or args.before_final) and args.before_final != [guest_dedicated.HOOK]:
            parser.error(f"--single-guest requires exactly --before-final '{guest_dedicated.HOOK}'")
    if args.single_guest and (args.only or args.place is not None or args.threads != 1 or args.time_limit != 3600):
        parser.error("--single-guest requires the full run with the committed thread count and time limits")

    def git(*what):
        return subprocess.run(["git", "-C", args.repo, *what], check=True, capture_output=True, text=True).stdout.strip()

    exceptions = named_evidence.read_exceptions(args.exceptions)
    present = set(named_evidence.programs(args.repo))
    named_programs, named_tests, _ = named_evidence.named(args.repo, {})
    wanted = sorted(key for key in (set(named_programs) | {key for key, _ in named_tests} | set(named_evidence.named_libs(args.repo)) | set(named_evidence.must_run(args.repo) or ()) | named_evidence.required_programs(args.repo)) & present
                    if exceptions.get(key + ("*",), ("",))[0] not in ("not-evidence", "not-run-since-migration"))
    not_run = sorted(key[:2] for key, line in exceptions.items() if key[2] == "*" and line[0] == "not-run-since-migration")
    if args.only:
        unknown = set(args.only) - {f"{crate}--{program}" for crate, program in wanted}
        if unknown:
            parser.error("not a named program: " + ", ".join(sorted(unknown)))
        wanted = [key for key in wanted if f"{key[0]}--{key[1]}" in args.only]
    for crate, program in ([] if args.only else not_run):
        print(f"NOT RUN since the migration\t{crate}--{program}\tnot built and not run: taken out by a signed line; the check prints it as not run", flush=True)
    if args.place:
        assigned = named_evidence.places(args.repo)
        if assigned is None:
            parser.error(f"--place needs {named_evidence.PLACES}")
        without = [f"{crate}--{program}" for crate, program in wanted if (crate, program) not in assigned]
        if without:
            parser.error("no place for: " + ", ".join(without))
        if args.place not in assigned.values():
            parser.error(f"no program is given to place {args.place}")
        wanted = [key for key in wanted if assigned[key] == args.place]
    if args.single_guest and set(wanted) != set(named_evidence.places(args.repo) or {}):
        parser.error("--single-guest requires the complete committed assignment")
    if args.list:
        for crate, program in wanted:
            print(" ".join([f"{k}={v}" for k, v in ENVIRONMENT.get((crate, program), {}).items()] + [shlex.join(command(crate, program, args.threads))]))
        return 0
    if not args.out:
        parser.error("--out is required")
    changed = git("status", "--porcelain")
    if changed:
        print(f"REFUSED: {len(changed.splitlines())} files differ from the commit or are untracked and not ignored; results would belong to no commit")
        return 1
    commit, tree = git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
    args.out = os.path.abspath(args.out)  # cargo runs a test binary in its crate's folder
    guest_run = single_guest.start(args.out) if args.single_guest else None
    if not guest_run and os.path.exists(os.path.join(args.out, single_guest.RECEIPT)):
        parser.error("cannot rerun individual programs in a single-guest folder")
    if guest_run:
        folder = guest_dedicated.prepare(args.out, guest_run)
    files = {}
    os.makedirs(os.path.join(args.out, "logs"), exist_ok=True)
    bad = retired = 0
    limits = time_limits(args.repo)
    for crate, program in wanted:
        name = f"{crate}--{program}"
        measurement = (crate, program) in named_evidence.RELEASE_MEASUREMENTS
        run = command(crate, program, args.threads)
        limit = limits.get(name, args.time_limit)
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
                    and message.get("profile", {}).get("test") and (
                        "lib" in message["target"]["kind"] if program == "lib"
                        else message["target"]["name"] == program and "test" in message["target"]["kind"]):
                if measurement and (message["profile"].get("debug_assertions") is not False
                                    or "test-support" not in message.get("features", [])):
                    raise SystemExit(f"{name} must be a release test binary with test-support")
                binary = message["executable"]
        if built.returncode or not binary:
            print(f"NOT BUILT\t{name}\tno result file is written; the check reads the program as missing")
            bad += 1
            continue
        dedicated_av = guest_run and (crate, program) == guest_dedicated.AV_PROGRAM
        if dedicated_av:
            listed_digest = guest_dedicated.binary_digest(binary)
        listing = subprocess.run([binary, "--list", "--format=terse", "--include-ignored"], cwd=args.repo, env=env,
                                 capture_output=True, text=True, check=True).stdout
        listed = [line[:-len(": test")] for line in listing.splitlines() if line.endswith(": test")]
        results = os.path.join(args.out, "logs", name + ".libtest.log")
        if os.path.exists(results):
            os.remove(results)
        output = os.path.join(args.out, "logs", name + ".log")
        with open(output, "w") as log:
            stamp = f" run {guest_run}" if measurement and guest_run else ""
            log.write(f"# {name} commit {commit} tree {tree} time limit {limit} s{stamp}\n")
            log.flush()
            try:
                code = subprocess.run(run + ["--logfile", results], cwd=args.repo, env=env, stdout=log,
                                      stderr=subprocess.STDOUT, timeout=limit).returncode
            except subprocess.TimeoutExpired:
                code = "time limit"
            if measurement:
                log.write(f"\n# cargo exit {code}\n")
        report = None
        if measurement:
            with open(output, "rb") as handle:
                report = hashlib.sha256(handle.read()).hexdigest()
        if not os.path.isfile(results):
            open(results, "w").close()
        with open(results, "rb") as handle:
            data = handle.read()
        states = named_evidence.read_run_log(data.decode(errors="replace"))
        text = result_file(crate, program, commit, tree, listed, states, shlex.join(run), hashlib.sha256(data).hexdigest(),
                           args.place or "one", guest_run, report)
        result_path = os.path.join(args.out, name + ".tsv")
        with open(result_path, "w") as handle:
            handle.write(text)
        if measurement:
            issue = named_evidence.measurement_problem(result_path, text.partition("\n")[0], (crate, program),
                                                       {test: states.get(test) for test in listed}, commit, tree, data)
            if issue:
                print(f"{issue}\t{name}", flush=True)
                bad += 1
        if guest_run:
            files[name + ".tsv"] = hashlib.sha256(text.encode()).hexdigest()
        counts = {state: sum(1 for test in listed if states.get(test, "fail") == state) for state in named_evidence.STATES}
        print(f"RAN\t{name}\texit {code}\t" + "\t".join(f"{counts[state]} {state}" for state in named_evidence.STATES), flush=True)
        excused = named_evidence.only_retired_failed(crate, program, listed, states, code, exceptions)
        if excused:
            print(f"RETIRED, RED\t{name}\t{len(excused)} tests, each with a signed line; the final check judges the lines", flush=True)
        retired += len(excused)
        bad += (bool(counts["fail"]) or code != 0) and not excused
        if dedicated_av:
            bad += not guest_dedicated.av(args.repo, folder, binary, listed_digest, exceptions, commit)
    for extra in args.before_final:
        code = (guest_dedicated.refusal(args.repo, folder) if guest_run
                else subprocess.run(extra, shell=True, cwd=args.repo).returncode)
        print(f"BEFORE THE FINAL CHECK\texit {code}\t{extra}", flush=True)
        bad += code != 0
    if (git("rev-parse", "HEAD"), git("status", "--porcelain")) != (commit, ""):
        print("FAIL: the commit or a file that is not ignored changed while the programs ran")
        return 1
    if guest_run:
        single_guest.finish(args.out, guest_run, files, not bad, exceptions, commit, tree)
    if args.final:
        check = subprocess.run([sys.executable, os.path.join(ROOT, "scripts", "check-named-evidence-ran.py"), "--repo", args.repo,
                                "--results", args.out, "--exceptions", args.exceptions, "--final", "--quiet", *(["--single-guest"] if guest_run else [])]).returncode
        if bad and not check:
            print("FAIL: a program was red, was not built, or a command before the final check did not exit 0")
        return 1 if check or bad else 0
    if retired and not bad:
        print(f"NOT JUDGED: {retired} red tests have signed lines; only the final check says whether the lines are valid")
    return 1 if bad or retired else 0


if __name__ == "__main__":
    sys.exit(main())
