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

--place NAME runs the programs that scripts/fixtures/confirming-run-places.tsv gives to NAME (the guest and the
cloud machines share the last step; the file is committed before the run). Each result file says "place NAME
arch <machine>" and its program file, size and stack setting; the folder gets machine.json. A program with the
place "spread" runs here only the parts that confirming-run-part-places.tsv gives to NAME, one part file each.
The final check, made once over all directories, refuses a result that is not from its program's place or
without its machine record, and stops on a second result file for one program; a red program is never moved.
--repeat-timed crate--program::test (with --place and --out) runs one red test once more, alone: only a test
that confirming-run-timed-tests.tsv names, in the folder of its red result, or with --place guest in the ARM
Linux guest after it was red twice (lib/cloud_machines.py).

--single-guest runs every assigned program on one local Ubuntu 24.04 ARM64 guest, in a fresh
folder with the exact --before-final command in confirming-run-commands.txt. The incoming-call
address and the verified AV fixture directory and ffmpeg must be available on the guest. No --place
or --only. Use --final or check the same folder with --single-guest --final.

A program that scripts/fixtures/confirming-run-parts.tsv divides runs part after part from one program
file, each part with its own log, list and time limit (scripts/lib/program_parts.py); it still has one
result file. Such a program is not run a second time into the same DIR: a red part stays there.

The programs of scripts/fixtures/confirming-run-order.txt run first, in its order; the others follow by name.
At its time limit a program is ended together with everything it started.

--delete-programs deletes each test program's file after its run, for a guest whose disk does not hold
all of them: only the exact file that cargo named and that ran, only when the run was green and its
records were read back (scripts/lib/program_files.py). Each run log names the file's sha256 and size.
"""
import argparse
import glob
import hashlib
import json
import os
import platform
import shlex
import signal
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from lib import cloud_machines, guest_dedicated, named_evidence, program_files, program_parts, single_guest  # noqa: E402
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


def target_folder(repo):
    found = subprocess.run(["cargo", "metadata", "--locked", "--offline", "--no-deps", "--format-version", "1"], cwd=repo,
                           check=True, capture_output=True, text=True).stdout
    return json.loads(found)["target_directory"]


# Programs that run first, in this order ("crate--program" a line); the others follow by name.
ORDER = "scripts/fixtures/confirming-run-order.txt"


def in_run_order(repo, wanted):
    path = os.path.join(repo, ORDER)
    first = []
    if os.path.isfile(path):
        with open(path) as handle:
            first = [line.strip() for line in handle if line.strip() and not line.startswith("#")]
    names = [f"{crate}--{program}" for crate, program in wanted]
    if len(set(first)) != len(first):
        raise SystemExit(f"{path}: a program stands twice")
    # A part of the programs runs with --only or --place; a name that is not among them is left out here.
    place = {name: number for number, name in enumerate(first)}
    return [key for _, key in sorted(zip(names, wanted), key=lambda pair: (place.get(pair[0], len(first)), pair[0]))]


def log_head(first, digest, size, env):
    """The first lines of a run log: what runs, the program file, and the stack setting in force for it
    (from the table above or from the shell that started the run), also when there is none."""
    return (f"# {first}\n# program sha256 {digest} bytes {size}\n"
            f"# RUST_MIN_STACK {env.get('RUST_MIN_STACK') or 'not set'}\n")


def test_names(binary, filters, repo, env):
    """The program's own list of its tests, ignored ones included, with these name filters."""
    listing = subprocess.run([binary, "--list", "--format=terse", "--include-ignored", *filters], cwd=repo, env=env,
                             capture_output=True, text=True, check=True).stdout
    return [line[:-len(": test")] for line in listing.splitlines() if line.endswith(": test")]


def run_once(run, results, output, first_lines, limit, repo, env, last_line=False):
    """Runs one cargo command with libtest's file at `results` and its output at `output`: (exit, libtest's bytes)."""
    if os.path.exists(results):
        os.remove(results)
    with open(output, "w") as log:
        log.write(first_lines)
        log.flush()
        # Its own process group: at the time limit cargo, the program and what the program started all end,
        # so that nothing of it runs beside the next program or part.
        child = subprocess.Popen(run + ["--logfile", results], cwd=repo, env=env, stdout=log,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        try:
            code = child.wait(timeout=limit)
        except subprocess.TimeoutExpired:
            code = "time limit"
        finally:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            child.wait()
        if last_line:
            log.write(f"\n# cargo exit {code}\n")
    if not os.path.isfile(results):
        open(results, "w").close()
    with open(results, "rb") as handle:
        return code, handle.read()


def run_parts(stem, rows, run, binary, listed, head, limits, repo, env):
    """Runs a divided program's parts in turn: (states, record for the first line, commands, exits, files)."""
    files = {f"{stem}.whole.list": program_parts.list_text(listed).encode()}
    lists = {part: test_names(binary, words, repo, env) for part, words in rows}
    for part, names in lists.items():
        files[f"{stem}.{part}.list"] = program_parts.list_text(names).encode()
    for path, data in files.items():
        with open(path, "wb") as handle:
            handle.write(data)
    states, record, codes = {}, [], []
    for part, words in rows:
        before = program_files.digest(binary)
        limit = limits[f"{os.path.basename(stem)}.{part}"]
        code, data = run_once(run + words, f"{stem}.{part}.libtest.log", f"{stem}.{part}.log",
                              head(limit, before, f" part {part}"), limit, repo, env)
        files[f"{stem}.{part}.libtest.log"] = data
        codes.append(code)
        said = str(code).replace(" ", "-")
        states.update(program_parts.states(lists[part], named_evidence.read_run_log(data.decode(errors="replace")), said))
        record.append((part, program_parts.sha(data), program_parts.sha(files[f"{stem}.{part}.list"]), before, said))
        print(f"PART\t{os.path.basename(stem)}.{part}\texit {code}\t{len(lists[part])} tests", flush=True)
    after = program_files.digest(binary) if os.path.isfile(binary) else "0" * 64
    wrong = program_parts.coverage_problem(listed, list(lists.values()))
    if not wrong and {row[3] for row in record} != {after}:
        wrong = "PARTS OF MORE THAN ONE PROGRAM FILE"
    if wrong:
        print(f"{wrong}\t{os.path.basename(stem)}", flush=True)
        states = dict.fromkeys(listed, "fail")
    return (states, program_parts.header(record, program_parts.sha(files[f"{stem}.whole.list"]), after),
            " ; ".join(shlex.join(run + words) for _, words in rows), codes, files)


def run_spread(name, mine, rows, run, binary, listed, head, limits, repo, env, out, stamp):
    """Runs this machine's parts of a program that is spread over machines and writes one part file for each:
    (all green, {path: bytes written}, output logs). Every machine lists the whole program and every part."""
    stem = os.path.join(out, "logs", name)
    lists = {part: test_names(binary, words, repo, env) for part, words in rows}
    whole = program_parts.list_text(listed).encode()
    files, outputs, green = {f"{stem}.whole.list": whole}, [], True
    wrong = program_parts.coverage_problem(listed, list(lists.values()))
    if wrong:
        print(f"{wrong}\t{name}", flush=True)
    for part, words in rows:
        if part not in mine:
            continue
        files[f"{stem}.{part}.list"] = program_parts.list_text(lists[part]).encode()
    for path, data in files.items():
        with open(path, "wb") as handle:
            handle.write(data)
    for part, words in rows:
        if part not in mine:
            continue
        before, limit = program_files.digest(binary), limits[f"{name}.{part}"]
        code, data = run_once(run + words, f"{stem}.{part}.libtest.log", f"{stem}.{part}.log",
                              head(limit, before, f" part {part}"), limit, repo, env)
        said = str(code).replace(" ", "-")
        states = program_parts.states(lists[part], named_evidence.read_run_log(data.decode(errors="replace")), said)
        if wrong or program_files.digest(binary) != before:
            states = dict.fromkeys(lists[part], "fail")
        text = cloud_machines.part_text(name, part, *stamp[:2], lists[part], states, data, program_parts.sha(whole), before,
                                        os.stat(binary).st_size, env.get("RUST_MIN_STACK", "not-set"), said, named_evidence.JUDGED,
                                        stamp[2], shlex.join(run + words))
        path = os.path.join(out, f"{name}.{part}.part")
        with open(path, "w") as handle:
            handle.write(text)
        files.update({f"{stem}.{part}.libtest.log": data, path: text.encode()})
        outputs.append(f"{stem}.{part}.log")
        counts = {state: sum(1 for one in states.values() if one == state) for state in named_evidence.STATES}
        print(f"RAN PART\t{name}.{part}\texit {code}\t" + "\t".join(f"{counts[state]} {state}" for state in named_evidence.STATES), flush=True)
        green = green and not counts["fail"] and code == 0
    return green, files, outputs


def build_program(run, env, repo, log_path, program):
    """Builds one test program: the path cargo names for it, or None."""
    with open(log_path, "w") as log:
        built = subprocess.run(run[:run.index("--")] + ["--no-run", "--message-format=json"], cwd=repo, env=env,
                               stdout=subprocess.PIPE, stderr=log, text=True)
    binary = None
    for line in built.stdout.splitlines():
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if message.get("reason") == "compiler-artifact" and message.get("executable") and message.get("profile", {}).get("test") and (
                "lib" in message["target"]["kind"] if program == "lib"
                else message["target"]["name"] == program and "test" in message["target"]["kind"]):
            binary = message["executable"]
    return None if built.returncode else binary


def repeat_timed(args, git, known, assigned, parser):
    """Runs one red test once more, alone. Only a test of the committed list, only once, only where it was red
    (or, with the place guest, in the ARM Linux guest after it was red twice on its machine)."""
    name, _, test = args.repeat_timed.partition("::")
    crate, _, program = name.rpartition("--")
    if (crate, program) not in known or not test:
        parser.error("--repeat-timed takes crate--program::the test's full name")
    if (crate, program) in named_evidence.RELEASE_MEASUREMENTS or not cloud_machines.may_repeat(args.repo, crate, program, test):
        parser.error(f"{cloud_machines.TIMED} does not name this test: a red that is not about a judged time is never repeated")
    place = assigned.get((crate, program))
    if place == cloud_machines.SPREAD:
        place = None  # the part that holds the test says it below
    if git("status", "--porcelain"):
        parser.error("the checkout is not clean")
    cloud_machines.refuse_root()
    commit, tree = git("rev-parse", "HEAD"), git("rev-parse", "HEAD^{tree}")
    out = os.path.abspath(args.out)
    if any(one.get("program") == name and one.get("test") == test and one.get("place") == args.place
           for one in (cloud_machines.read_repeats(out) if os.path.isdir(out) else [])):
        parser.error("this test was repeated here already; one repeat, and it stays")
    if args.place == cloud_machines.GUEST:
        if (platform.system(), platform.machine()) != ("Linux", "aarch64") or place == cloud_machines.GUEST:
            parser.error("the deciding run is for a test of a cloud program, in the ARM Linux guest")
    else:
        wrong = cloud_machines.record_problem(out, args.place, commit, tree)
        if wrong:
            parser.error(f"a repeat runs on the machine of the red result, in its folder: {wrong}")
        red = False
        for path in [os.path.join(out, name + ".tsv")] + sorted(glob.glob(os.path.join(out, name + ".*.part"))):
            if os.path.isfile(path):
                with open(path) as handle:
                    lines = handle.read().splitlines()
                said = f" place {args.place} arch " in lines[0].partition(" command ")[0]
                red = red or (said and f"{test}\tfail" in lines[1:])
        if not red or place not in (None, args.place):
            parser.error("this folder holds no red result of this test from this place")
    os.makedirs(os.path.join(out, "logs"), exist_ok=True)
    short = cloud_machines.is_cloud(args.place) and cloud_machines.disk_problem(args.place, target_folder(args.repo))
    if short:
        print(short, flush=True)
        return 1
    os.environ.update(cloud_machines.build_environment(args.place))
    run, env = command(crate, program, 1), dict(os.environ, **ENVIRONMENT.get((crate, program), {}))
    stem = cloud_machines.repeat_stem(out, name, args.place, test)
    binary = build_program(run, env, args.repo, stem + ".build.log", program)
    if not binary:
        print(f"NOT BUILT\t{name}\tno repeat is recorded")
        return 1
    digest, size = program_files.digest(binary), os.stat(binary).st_size
    ran = run + ["--exact", test]
    limit = time_limits(args.repo).get(name, args.time_limit)
    code, data = run_once(ran, stem + ".libtest.log", stem + ".log",
                          log_head(f"{name} repeat of {test} alone commit {commit} tree {tree} time limit {limit} s", digest, size, env),
                          limit, args.repo, env, True)
    states = named_evidence.read_run_log(data.decode(errors="replace"))
    state = states.get(test, "fail") if list(states) == [test] and code in (0, 101) else "fail"
    if (git("rev-parse", "HEAD"), git("status", "--porcelain")) != (commit, ""):
        print("FAIL: the commit or a file that is not ignored changed while the test ran; no repeat is recorded")
        return 1
    cloud_machines.add_repeat(out, {
        "program": name, "test": test, "place": args.place, "arch": platform.machine(), "os": platform.system(), "commit": commit,
        "tree": tree, "program_sha256": digest, "bytes": size, "stack": env.get("RUST_MIN_STACK", "not-set"), "command": shlex.join(ran),
        "exit": code, "state": state, "libtest": os.path.relpath(stem + ".libtest.log", out), "log": os.path.relpath(stem + ".log", out),
        "libtest_sha256": cloud_machines.sha(data), "tests_at_once": 1, "load_before": cloud_machines.load(),
        "ended": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
    print(f"REPEATED ALONE\t{name}\t{test}\t{state}\ton {args.place}; the final check prints it", flush=True)
    return 0 if state == "pass" else 1


def result_file(crate, program, commit, tree, listed, states, ran, digest, place="one", guest_run=None, measurement_digest=None, parts=None,
                built=""):
    """The text of one result file. `states` is what libtest's file said; a listed test it does not
    hold did not finish and is a failure."""
    location = single_guest.stamp(guest_run) if guest_run else f"place {place} arch {platform.machine()}"
    proof = f"measurement {measurement_digest} " if measurement_digest else ""
    said = parts or f"results {digest}"
    lines = [f"# {crate}--{program} commit {commit} tree {tree} listed {len(listed)} {said} {built}"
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
    parser.add_argument("--delete-programs", action="store_true", help="delete each test program after a green run whose records were read back")
    parser.add_argument("--repeat-timed", metavar="crate--program::test",
                        help="with --place and --out: run this red test once more, alone (only a test of the committed list of timed tests)")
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
        wrong = cloud_machines.assignment_problem(assigned, program_parts.read(args.repo), cloud_machines.part_places(args.repo))
        if wrong:
            parser.error(wrong)
        if args.repeat_timed:
            if not args.out or args.only or args.final or args.before_final or args.list:
                parser.error("--repeat-timed takes --place and --out only")
            return repeat_timed(args, git, set(wanted), assigned, parser)
        own_parts = {key: [part for part, place in parts.items() if place == args.place]
                     for key, parts in cloud_machines.part_places(args.repo).items()}
        if args.place == cloud_machines.SPREAD or (args.place not in assigned.values() and not any(own_parts.values())):
            parser.error(f"no program is given to place {args.place}")
        if args.place != cloud_machines.GUEST and args.threads != 1:
            parser.error("a cloud place runs one test at a time")
        wanted = [key for key in wanted if assigned[key] == args.place or own_parts.get(key)]
    elif args.repeat_timed:
        parser.error("--repeat-timed needs --place")
    own_parts = own_parts if args.place else {}
    if args.single_guest and set(wanted) != set(named_evidence.places(args.repo) or {}):
        parser.error("--single-guest requires the complete committed assignment")
    wanted = in_run_order(args.repo, wanted)
    divisions, limits = program_parts.read(args.repo), time_limits(args.repo)
    for key, rows in divisions.items():
        if key in named_evidence.RELEASE_MEASUREMENTS or key == guest_dedicated.AV_PROGRAM:
            parser.error(f"{'--'.join(key)} cannot run in parts")
        without = [part for part, _ in rows if f"{'--'.join(key)}.{part}" not in limits]
        if without:
            parser.error(f"no time limit for {'--'.join(key)}: " + ", ".join(without))
    if args.list:
        for crate, program in wanted:
            for part, words in divisions.get((crate, program), [("", [])]):
                if own_parts.get((crate, program)) and part not in own_parts[(crate, program)]:
                    continue
                print(" ".join([f"{k}={v}" for k, v in {**cloud_machines.build_environment(args.place), **ENVIRONMENT.get((crate, program), {})}.items()]
                               + [shlex.join(command(crate, program, args.threads) + words)]))
        return 0
    if not args.out:
        parser.error("--out is required")
    short = cloud_machines.is_cloud(args.place) and cloud_machines.disk_problem(args.place, target_folder(args.repo))
    if short:
        print(short, flush=True)
        return 1
    os.environ.update(cloud_machines.build_environment(args.place))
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
    machine = cloud_machines.begin(args.out, args.place, commit, tree, args.threads) if args.place else None
    bad = retired = 0
    for crate, program in wanted:
        earlier = [entry for folder in (args.out, os.path.join(args.out, "logs")) for entry in os.listdir(folder)
                   if entry.startswith(f"{crate}--{program}.")]
        if (crate, program) in divisions and earlier:
            parser.error(f"{crate}--{program} runs in parts and already has records in this folder; they stay, use another folder")
    programs = program_files.Programs(target_folder(args.repo), lambda line: print(line, flush=True)) if args.delete_programs else None
    for crate, program in wanted:
        name = f"{crate}--{program}"
        measurement = (crate, program) in named_evidence.RELEASE_MEASUREMENTS
        run = command(crate, program, args.threads)
        limit = limits.get(name, args.time_limit)
        env = dict(os.environ, **ENVIRONMENT.get((crate, program), {}))
        build = run[:run.index("--")] + ["--no-run", "--message-format=json"]
        if machine:
            cloud_machines.built(machine, name, build)
        if programs:
            programs.make_room()
        build_log = os.path.join(args.out, "logs", name + ".build.log")
        with open(build_log, "w") as log:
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
        built_digest, size = program_files.digest(binary), os.stat(binary).st_size
        listed = test_names(binary, [], args.repo, env)
        stem = os.path.join(args.out, "logs", name)

        def head(limit, digest, part=""):
            stamp = f" run {guest_run}" if measurement and guest_run else ""
            return log_head(f"{name}{part} commit {commit} tree {tree} time limit {limit} s{stamp}", digest, size, env)

        division, report, record = divisions.get((crate, program)), None, None
        if own_parts.get((crate, program)):
            green, kept, outputs = run_spread(name, own_parts[(crate, program)], division, run, binary, listed, head, limits,
                                              args.repo, env, args.out, (commit, tree, args.place))
            bad += not green
            if programs:
                records = {path: program_parts.sha(content) for path, content in kept.items()}
                records.update({path: program_files.digest(path) for path in (build_log, *outputs)})
                programs.done(name, binary, program, built_digest, records, green)
            continue
        if division:
            states, record, ran, codes, kept = run_parts(stem, division, run, binary, listed, head, limits, args.repo, env)
            outputs = [f"{stem}.{part}.log" for part, _ in division]
            code = next((one for one in codes if one != 0), 0)
            data = None
        else:
            code, data = run_once(run, stem + ".libtest.log", stem + ".log", head(limit, built_digest), limit, args.repo, env, measurement)
            kept, outputs, ran = {stem + ".libtest.log": data}, [stem + ".log"], shlex.join(run)
            states = named_evidence.read_run_log(data.decode(errors="replace"))
            if measurement:
                report = program_files.digest(stem + ".log")
        text = result_file(crate, program, commit, tree, listed, states, ran, hashlib.sha256(data or b"").hexdigest(),
                           args.place or "one", guest_run, report, record,
                           f"program {built_digest} bytes {size} stack {env.get('RUST_MIN_STACK', 'not-set')} ")
        result_path = os.path.join(args.out, name + ".tsv")
        with open(result_path, "w") as handle:
            handle.write(text)
        issue = None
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
        green = not counts["fail"] and code == 0 and not issue
        if dedicated_av:
            passed = guest_dedicated.av(args.repo, folder, binary, built_digest, exceptions, commit)
            bad += not passed
            green = green and passed
        if programs:
            # What was written is the record; build and run logs are complete only now.
            records = {path: program_parts.sha(content) for path, content in {**kept, result_path: text.encode()}.items()}
            records.update({path: program_files.digest(path) for path in (build_log, *outputs)})
            named = crate.replace("-", "_") if program == "lib" else program
            programs.done(name, binary, named, built_digest, records, green)
    for extra in args.before_final:
        code = (guest_dedicated.refusal(args.repo, folder) if guest_run
                else subprocess.run(extra, shell=True, cwd=args.repo).returncode)
        print(f"BEFORE THE FINAL CHECK\texit {code}\t{extra}", flush=True)
        bad += code != 0
    if (git("rev-parse", "HEAD"), git("status", "--porcelain")) != (commit, ""):
        print("FAIL: the commit or a file that is not ignored changed while the programs ran")
        if machine:
            cloud_machines.finish(args.out, machine, False)
        return 1
    if machine:
        cloud_machines.finish(args.out, machine, True)
    for log in cloud_machines.not_checked(args.out):
        print(f"A TEST SAID NOT CHECKED\t{log}\tits program belongs in a place where the test can check", flush=True)
        bad += 1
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
