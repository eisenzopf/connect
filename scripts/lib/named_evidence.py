"""Which test programs and tests are NAMED as evidence, and what a run's result files say about them.

Reads only. A checker that confirms a test is named does not confirm that it ran; this module joins the two.
"""
import collections
import glob
import hashlib
import importlib.util
import json
import os
import re
import sys

from . import cloud_machines, program_parts

NAMING = ["scripts/*.py", "scripts/*.mjs", "scripts/*.sh", "scripts/lib/**/*", "scripts/fixtures/**/*", "scripts/video/*",
          "docs/evidence/gate-6/*.json", "docs/gate-6-acceptance.json", "docs/gate-6-uctp-coverage.json",
          "docs/developer/*.json", "docs/developer/*.csv", "docs/developer/orchestration-readiness/*.json",
          "docs/developer/validation/*.json", "contracts/*.json"]
# This module, its checker and the rulings file name tests in order to report on them, not as evidence.
NOT_NAMING = {"scripts/lib/named_evidence.py", "scripts/lib/single_guest_scope.py", "scripts/check-named-evidence-ran.py",
              "scripts/fixtures/named-evidence-exceptions.tsv",
              # A list of known failures claims nothing passed (ruled 2026-12-28). Its tests stay judged
              # as members of the Store library, which is required through other names.
              "docs/developer/store-library-failures-8d768b72d.csv",
              # The list of tests required by name is read by its cells (required_by_name): the crate and
              # program cells name the program, the test cell the test. Its reason cell is free text and
              # names nothing, so a sentence there can neither add a program nor hide one.
              "scripts/fixtures/required-tests-by-name.tsv",
              # The run's notes explain files that no command names; a note is the opposite of a claim.
              "scripts/fixtures/confirming-run-notes.tsv"}
TOKEN = re.compile(r'[A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)*')
TESTFILE = re.compile(r'crates/([a-z0-9-]+)/tests/([a-z0-9_]+)\.rs')
DASHTEST = re.compile(r'--test[ =",\']+([a-z0-9_]+)')
STATES = ("pass", "fail", "ignored")
KINDS = ("known-red", "ignored-by-design", "ignored-not-evidence", "not-evidence",
         "not-run-since-migration", "no-fault-fails-it", "accepted-red-at")
SIGNERS = ("independent validator", "adversarial validator")
# The owner's decision of 2026-12-29: old proofs are no longer ported one by one. What is taken out of
# the confirming run is listed on this page, by name, and a line of these two kinds must be on it.
NOT_RUN_PAGE = "docs/engineering/gate-6-tests-not-ported.md"
NOT_RUN_SIGNERS = SIGNERS + ("owner",)
NOT_RUN_WORDS = "not known whether the product still does this"
# The owner's signature says when and where the owner said it: "owner 2026-12-29 <where>". The bare word
# would also match "route owner".
OWNER_SIGNED = re.compile(r'(?:^|; *)owner \d{4}-\d{2}-\d{2} [^;\s][^;]*')
# Programs the confirming run must run whatever else is decided: one "crate--program" per line. A line that
# takes one of them out, a line that excuses one of their tests (but for a retired one, see COVERED), a missing result file for one, or a missing
# list fails the check: these programs ran under plain cargo before, where any red test failed the run.
MUST_RUN = "scripts/fixtures/confirming-run-programs.txt"


# Where each program of the confirming run runs when the last step is split over two Linux places:
# "crate--program<TAB>place". Committed before the run. Each program runs in exactly one place; a result file
# says its place and its machine's architecture, and the final check refuses a result from another place.
PLACES = "scripts/fixtures/confirming-run-places.tsv"


def places(repo):
    path = os.path.join(repo, PLACES)
    if not os.path.isfile(path):
        return None
    out = {}
    for number, line in enumerate(_read(path).splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        cols = line.split("\t")
        if len(cols) != 2 or "--" not in cols[0] or not re.fullmatch(r'[a-z0-9-]+', cols[1]):
            raise SystemExit(f"{path}:{number}: a line reads crate--program<TAB>place")
        key = tuple(cols[0].split("--", 1))
        if key in out:
            raise SystemExit(f"{path}:{number}: {cols[0]} has a second place")
        out[key] = cols[1]
    return out


def checkers_naming(repo, crate, program):
    """The scripts (not their tests) that start `program` with --test. Their sources are bound by digest in
    evidence records, so they are not changed; the check names them instead, and none of them is evidence
    for a program that was taken out."""
    out = []
    for pattern in ("*.py", "*.mjs", "*.sh"):
        for path in sorted(glob.glob(os.path.join(repo, "scripts", pattern))):
            text = _read(path)
            if program in DASHTEST.findall(text) and (crate in text or "-p" not in text):
                out.append(os.path.relpath(path, repo))
    return out


# What the run's record must say about a test file that no command of the run names: the file, why it is
# not run, and the entry of the follow-ups page that keeps it ("path<TAB>why<TAB>start of the entry").
RUN_NOTES = "scripts/fixtures/confirming-run-notes.tsv"
FOLLOW_UPS = "docs/engineering/gate-6-follow-ups.md"


def run_notes(repo):
    """(lines to print, failures). A note for a file that is gone, or whose entry the follow-ups page does
    not hold, fails: the record would point at nothing."""
    path = os.path.join(repo, RUN_NOTES)
    if not os.path.isfile(path):
        return [], []
    page = _read(os.path.join(repo, FOLLOW_UPS)) if os.path.isfile(os.path.join(repo, FOLLOW_UPS)) else ""
    lines, failures = [], []
    for number, line in enumerate(_read(path).splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        cols = line.split("\t")
        if len(cols) != 3 or not all(col.strip() for col in cols):
            raise SystemExit(f"{path}:{number}: a note reads path<TAB>why<TAB>start of its entry in {FOLLOW_UPS}")
        lines.append(f"RUN NOTE\t{cols[0]}\tno command of this run names it: {cols[1]}\tkept at {FOLLOW_UPS}: \"{cols[2]}\"")
        if not os.path.isfile(os.path.join(repo, cols[0])):
            failures.append(f"RUN NOTE WITHOUT ITS FILE\t{cols[0]}\tremove the note")
        elif not any(entry.lstrip("- ").startswith(cols[2]) for entry in page.splitlines()):
            failures.append(f"RUN NOTE WITHOUT ITS ENTRY\t{cols[0]}\t{FOLLOW_UPS} has no entry that starts \"{cols[2]}\"")
    return lines, failures


# One test of such a program may still be set aside as retired, by a not-run-since-migration line whose
# reason starts with the tests of today that prove what it guarded: "covered by crate--program::test; why",
# with one "covered by" for each. Each must stand in the list of tests required by name under its full
# name, and pass in this run under that name; a name that only fits by its end does not count.
COVERED = re.compile(r'covered by ([a-z0-9-]+)--([A-Za-z0-9_]+)::([A-Za-z0-9_:]+)')


def covering_problem(repo, results, exceptions, reason):
    """None when the line's reason names its covering tests and each is required by name and passed."""
    covers = []
    for part in (part.strip() for part in reason.split(";")):
        found = COVERED.fullmatch(part)
        if not found:
            break
        covers.append(found.groups())
    if not covers:
        return 'it names no covering test ("covered by crate--program::test; why")'
    if reason.count("covered by ") != len(covers):
        return "a covering test is named in a form or a place the check does not read"
    wanted = {row[:3] for row in required_by_name(repo) or ()}
    for cover in covers:
        crate, program, test = cover
        name = f"its covering test {crate}--{program}::{test}"
        if cover not in wanted:
            return f"{name} is not in {REQUIRED_BY_NAME}"
        if cover in exceptions or (crate, program, "*") in exceptions:
            return f"{name} is excused by an exception line itself"
        tests = results.get((crate, program))
        if tests is None:
            return f"{name} has no result file"
        if test not in tests:
            return f"{name} is not in the binary's listing under that exact name"
        if tests[test] != "pass":
            return f"{name} " + ("is red" if tests[test] == "fail" else "is ignored, so it did not run")
    return None


# A test of such a program may also stand for something the product does not do in this version, when the
# owner accepted that as a limit: "accepted limit in docs/releases/<page>.md: "<sentence>"; why". The page must
# hold the sentence word for word, so the limit is published, and the owner signs the line. No covering test
# exists for what the product does not do; the check says so in its own kind of line.
LIMIT = re.compile(r'accepted limit in (docs/releases/[A-Za-z0-9._-]+\.md): "([^"]+)"')


def limit_problem(repo, reason, signed):
    """None when the line's reason names a published limit sentence and the owner signed the line."""
    found = LIMIT.fullmatch(reason.split(";")[0].strip())
    if not found:
        return 'it names no accepted limit ("accepted limit in docs/releases/<page>.md: "<sentence>"; why")'
    page, sentence = found.groups()
    path = os.path.join(repo, page)
    if not os.path.isfile(path):
        return f"{page} does not exist"
    if sentence not in " ".join(_read(path).split()):
        return f"{page} does not hold the sentence word for word"
    if not OWNER_SIGNED.search(signed):
        return "the owner did not sign the line"
    return None


# accepted-red-at: one test that is red only now and then, by a fault the owner accepted as a published limit.
# The reason reads: accepted limit in docs/releases/<page>.md: "<sentence>"; red only with '<words of the
# failure>' at <file>:<line>; why. A green run of the test stays green. A red one counts as the accepted limit
# only when the run's own output shows this test panicking at exactly that place with those words; red at any
# other place, or with other words, fails the run as any red test does. The line printed says which it was.
RED_AT = re.compile(r"red only with '([^']+)' at ([A-Za-z0-9_./-]+\.rs):(\d+)")


def red_at(reason):
    """(words, file, line) of an accepted-red-at reason, or None."""
    parts = [part.strip() for part in reason.split(";")]
    found = RED_AT.fullmatch(parts[1]) if len(parts) > 1 else None
    return (found.group(1), found.group(2), int(found.group(3))) if found else None


def red_at_problem(output, test, words, file, line):
    """None when the run's output shows `test` failing once, at file:line, with the words; else what differs."""
    blocks = re.findall(rf"^---- {re.escape(test)} stdout ----\n(.*?)(?=^---- |^failures:$|\Z)", output or "", re.M | re.S)
    if len(blocks) != 1:
        return f"the run's output holds {len(blocks)} failure reports of this test"
    places = re.findall(r"panicked at ([^\s:]+):(\d+):\d+:", blocks[0])
    if places != [(file, str(line))]:
        return "it is red at another place: " + (", ".join(f"{f}:{n}" for f, n in places) or "no panic place in its report")
    if words not in blocks[0]:
        return "it is red at that place with other words"
    return None


def only_retired_failed(crate, program, listed, states, code, exceptions):
    """The red tests of one run when the run may still count: each has a not-run-since-migration or an
    accepted-red-at line, libtest
    ended with its own exit for failed tests (101), and its file holds every listed test. Else none, and the
    run is red. Whether the lines are valid is the final check's to say (covering_problem)."""
    red = [test for test in listed if states.get(test, "fail") == "fail"]
    if code != 101 or any(test not in states for test in listed):
        return []
    lines = [exceptions.get((crate, program, test), ("",))[0] for test in red]
    # An accepted-red-at test may be red too; whether it is red at its accepted place is the final check's to say.
    return red if red and set(lines) <= {"not-run-since-migration", "accepted-red-at"} else []


def must_run(repo):
    path = os.path.join(repo, MUST_RUN)
    if not os.path.isfile(path):
        return None
    return [tuple(line.strip().split("--", 1)) for line in _read(path).splitlines() if line.strip() and not line.startswith("#")]


# Tests that must be there and pass under their exact names: each stands for an older test that was removed
# or taken out as "replaced by a named test of today". "crate<TAB>program<TAB>test<TAB>reason". No exception
# line can excuse one: a name that is missing, fits several tests, is red, is ignored or is excepted fails.
REQUIRED_BY_NAME = "scripts/fixtures/required-tests-by-name.tsv"
assert REQUIRED_BY_NAME in NOT_NAMING


def required_by_name(repo):
    path = os.path.join(repo, REQUIRED_BY_NAME)
    if not os.path.isfile(path):
        return None
    out, seen = [], set()
    for number, line in enumerate(_read(path).splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        cells = [cell.strip() for cell in line.split("\t")]
        if len(cells) != 4 or not all(cells):
            raise SystemExit(f"{path}:{number}: four tab-separated cells are needed: crate, program, test, reason")
        if tuple(cells[:3]) in seen:
            raise SystemExit(f"{path}:{number}: {cells[2]} is listed twice")
        seen.add(tuple(cells[:3]))
        out.append(tuple(cells))
    return out


def required_programs(repo):
    """The programs that the list of tests required by name makes the runner run and the check demand."""
    return {(crate, program) for crate, program, _test, _reason in required_by_name(repo) or ()}


# What a result file's first line says when the run refused the recording switch
# (scripts/lib/judging_run.py). It stands before "command", whose text is free.
JUDGED = "switch-unset CONNECT_TEST_RECORDS_SILENCE"


def _read(path):
    with open(path, errors="replace") as handle:
        return handle.read()


def programs(repo):
    """(crate, program) -> source path; a library's unit tests are program "lib"."""
    out = {}
    for cargo in sorted(glob.glob(os.path.join(repo, "crates", "*", "Cargo.toml"))):
        text = _read(cargo)
        crate = re.search(r'^name\s*=\s*"([^"]+)"', text, re.M).group(1)
        root = os.path.dirname(cargo)
        for path in sorted(glob.glob(os.path.join(root, "tests", "*.rs"))):
            out[(crate, os.path.basename(path)[:-3])] = os.path.relpath(path, repo)
        for name, path in re.findall(r'\[\[test\]\]\s*name\s*=\s*"([^"]+)"\s*path\s*=\s*"([^"]+)"', text):
            out[(crate, name)] = os.path.relpath(os.path.join(root, path), repo)
        if os.path.exists(os.path.join(root, "src", "lib.rs")):
            out[(crate, "lib")] = os.path.relpath(os.path.join(root, "src", "lib.rs"), repo)
    return out


def naming_files(repo):
    seen = []
    for pattern in NAMING:
        for path in sorted(glob.glob(os.path.join(repo, pattern), recursive=True)):
            rel = os.path.relpath(path, repo)
            if (os.path.isfile(path) and "/tests/" not in rel and "__pycache__" not in rel
                    and rel not in NOT_NAMING and rel not in seen):
                seen.append(rel)
    return seen


# In a debug profile libtest lists these measurements but ignores every one.
# The final check needs both the exact verdicts and the measured output.
RELEASE_MEASUREMENTS = {
    ("connect-durable", "pages"): {"pages_per_fact_v2_recipient_clustered_against_v3_seq_clustered",
                                    "pages_per_fact_through_the_v3_writer"},
    ("connect-durable", "wall_time"): {"ten_thousand_accept_finish_pairs"},
}


def measurement_rows(selector):
    """Every stdout row of each dedicated measurement, in the order the test emits it."""
    if selector == "pages_per_fact_through_the_v3_writer":
        for n in (1, 2, 16, 256):
            yield (rf"writer recipients={n} data_statements/fact=2\.00 "
                   r"vm_steps/fact=\d+\.\d pages_written/fact=\d+\.\d{3}")
        yield r"writer accept\+finish pages_written/pair=\d+\.\d{3}"
    elif selector == "pages_per_fact_v2_recipient_clustered_against_v3_seq_clustered":
        for n in (1, 2, 16, 256):
            for layout in ("v2_recipient_clustered", "v3_seq_clustered", "v3_inline_small_fanout"):
                statements = 1 if layout == "v3_inline_small_fanout" and n <= 2 else 2
                yield (rf"layout recipients={n} {layout} statements/fact={statements}\.00 "
                       r"vm_steps/fact=\d+\.\d pages_written/fact=\d+\.\d{3} stored_pages/fact=\d+\.\d{3} "
                       r"catchup_statements/recipient=\d+\.\d{2} catchup_vm_steps/recipient=\d+\.\d "
                       r"catchup_rows/recipient=\d+\.\d catchup_us/recipient=\d+\.\d")
    elif selector == "ten_thousand_accept_finish_pairs":
        # Acks can legitimately round to identical values. Require exactly twelve.
        for _ in range(12):
            yield r"slow_ack queued_at_ms=\d+\.\d latency_ms=\d+\.\d group=\d+"
        yield (r"group_detail acks=20000 over_20ms=\d+ over_50ms=\d+ over_100ms=\d+ "
               r"steady_after_50ms_acks=\d+ steady_p50_us=\d+ steady_p99_us=\d+ mean_group_seen_by_job=\d+\.\d")
        yield (r"wall_time pairs=10000 sequential_ms=\d+ sequential_ack_p50_us=\d+ sequential_ack_p99_us=\d+ "
               r"group512_ms=\d+ widest_group=\d+ group_ack_p50_us=\d+ group_ack_p99_us=\d+")
    else:
        raise ValueError(f"No measurement format for {selector}")


def measurement_output(text, program, names):
    """Require one complete Cargo run, each row under its own libtest success header."""
    lines = [line.strip() for line in re.sub(r"\x1b\[[0-9;]*m", "", text).splitlines() if line.strip()]
    starts = [i for i, line in enumerate(lines) if line.startswith("running ")]
    if len(starts) != 1:
        return False
    before = lines[1:starts[0]]
    # Cargo can emit build warnings. They cannot supply another result or measurement.
    if (len([s for s in before if s.startswith("Finished ")]) != 1
            or not any(s.startswith("Finished `release` profile ") for s in before)
            or [s.split(" (", 1)[0] for s in before if s.startswith("Running ")] != [f"Running tests/{program}.rs"]
            or any(s.startswith(("test ", "---- ", "successes:", "writer ", "layout ", "slow_ack ",
                                 "group_detail ", "wall_time ", "# cargo exit ")) for s in before)):
        return False
    count = len(names)
    expected = [f"running {count} test" + ("s" if count != 1 else "")]
    expected.extend(rf"test {name} \.\.\. ok" for name in names)
    expected.append("successes:")
    for name in names:
        expected.append(f"---- {name} stdout ----")
        expected.extend(measurement_rows(name))
    expected.extend(["successes:", *names,
                     rf"test result: ok\. {count} passed; 0 failed; 0 ignored; 0 measured; "
                     r"0 filtered out; finished in \d+(?:\.\d+)?s", "# cargo exit 0"])
    actual = lines[starts[0]:]
    return len(expected) == len(actual) and all(re.fullmatch(pattern, row) for pattern, row in zip(expected, actual))


def measurement_problem(path, head, key, tests, commit, tree, libtest):
    crate, program = key
    expected = (f"cargo test --locked --offline --no-fail-fast --release -p {crate} --features test-support "
                f"--test {program} -- --show-output --test-threads=1")
    prefix, _, command = head.partition(" command ")
    if command != expected:
        return "MEASUREMENT WITHOUT ITS EXACT RELEASE COMMAND"
    names = sorted(RELEASE_MEASUREMENTS[key])
    if tests != dict.fromkeys(names, "pass") or libtest.splitlines() != [f"ok {name}".encode() for name in names]:
        return "MEASUREMENT REQUIRES EXACTLY ONE LIBTEST SUCCESS FOR EACH ASSIGNED TEST"
    log = os.path.join(os.path.dirname(path), "logs", f"{crate}--{program}.log")
    if not os.path.isfile(log) or os.path.islink(log):
        return "MEASUREMENT LOG MISSING"
    with open(log, "rb") as handle:
        data = handle.read()
    if re.findall(r"\bmeasurement ([a-f0-9]{64})\b", prefix) != [hashlib.sha256(data).hexdigest()]:
        return "MEASUREMENT LOG CHANGED"
    text = data.decode(errors="replace")
    run = re.search(r" run ([a-f0-9]{32})$", prefix)
    stamp = run[0] if run else ""
    header = f"# {crate}--{program} commit {commit} tree {tree} time limit "
    if (not re.fullmatch(re.escape(header) + r"\d+ s" + stamp, text.partition("\n")[0])
            or not text.endswith("# cargo exit 0\n")):
        return "MEASUREMENT LOG FROM ANOTHER RUN OR UNSUCCESSFUL COMMAND"
    if not measurement_output(text, program, names):
        return "MEASUREMENT WITHOUT ONE COMPLETE PASSING CARGO REPORT"
    return None


def read_results(directories, commit=None, tree=None, not_before=None, problems=None, with_logs=False, assigned=None, parts=None,
                 repo=None, notices=None):
    """(crate, program) -> {test: state}. One file per program, written by the runner from the binary's own
    listing. First line:

        # crate--program commit <40 hex> tree <40 hex> listed <N> command <the command that ran>

    then one line per listed test, "name<TAB>state" or "state<TAB>name", state pass, fail or ignored.
    With `commit` given the header is enforced: a file for another commit or tree, one whose count of test
    lines differs from `listed`, one without a crate or a command, or one written before the commit was
    made (`not_before`, seconds) is reported in `problems` and not read.

    `with_logs` (the final run) also wants, beside each result file, logs/<crate>--<program>.libtest.log:
    the file libtest itself wrote. The header carries its sha256 ("results <64 hex>"), and every listed
    test must have in it the state the result file gives (a test it does not hold must read fail). So a
    state changed by hand in a result file is refused. A program that `parts` divides (program_parts.read)
    has one such file and one list for each part instead, and no other program may.

    A result from a cloud place (any place but "guest") needs its folder's machine record and, in its first
    line, its program file, size and stack setting. A program with the place "spread" has one part file from
    each machine instead of a result file. With `repo`, a red test of a cloud result counts as passed where its
    one repeat allows it; `notices` takes a line for each (all three: lib/cloud_machines.py)."""
    out, origin, records = {}, {}, {}
    for directory in directories:
        for path in sorted(glob.glob(os.path.join(directory, "**", "*.tsv"), recursive=True)):
            with open(path) as handle:
                lines = handle.read().splitlines()
            if not lines:
                continue
            head = lines[0]
            word = head.lstrip("# ").split()[0]
            crate, _, program = word.rpartition("--")
            tests = {}
            for line in lines[1:]:
                a, b = (line.split("\t") + [""])[:2]
                if a.lower() in STATES and b.lower() not in STATES:
                    tests[b] = a.lower()
                elif b.lower() in STATES:
                    tests[a] = b.lower()
                else:
                    raise SystemExit(f"{path}: unreadable line: {line}")
            if commit is not None:
                where = os.path.relpath(path, directory)
                ran = re.search(r'\bcommit ([0-9a-f]{40})\b', head)
                ran_tree = re.search(r'\btree ([0-9a-f]{40})\b', head)
                listed = re.search(r'\blisted (\d+)\b', head)
                wrong = None
                if not crate:
                    wrong = "RESULT WITHOUT A CRATE"
                elif not ran or not ran_tree or ran.group(1) != commit or ran_tree.group(1) != tree:
                    wrong = "RESULT FROM ANOTHER COMMIT"
                elif not listed or int(listed.group(1)) != len(tests) or len(tests) != len(lines) - 1:
                    wrong = "RESULT DOES NOT HOLD THE BINARY'S WHOLE LISTING"
                elif not re.search(r'\bcommand \S', head):
                    wrong = "RESULT WITHOUT ITS COMMAND"
                elif not_before is not None and os.path.getmtime(path) < not_before:
                    wrong = "RESULT OLDER THAN THE COMMIT"
                if not wrong and with_logs and JUDGED not in head.split(" command ", 1)[0]:
                    wrong = "RESULT DOES NOT SAY THAT THE RECORDING SWITCH WAS UNSET"
                if not wrong and assigned is not None:
                    said = re.search(r'\bplace ([a-z0-9-]+) arch (\S+)', head.split(" command ", 1)[0])
                    if (crate, program) not in assigned:
                        wrong = "RESULT OF A PROGRAM WITHOUT A PLACE"
                    elif not said or said.group(1) != assigned[(crate, program)]:
                        wrong = f"RESULT NOT FROM ITS PLACE ({assigned[(crate, program)]})"
                    elif said.group(1) not in cloud_machines.NOT_CLOUD and with_logs:
                        wrong = cloud_machines.record_problem(directory, said.group(1), commit, tree, records)
                        if not wrong and not cloud_machines.BUILT.search(head.split(" command ", 1)[0]):
                            wrong = "CLOUD RESULT WITHOUT ITS PROGRAM FILE AND STACK SETTING"
                    if not wrong:
                        origin[(crate, program)] = dict.fromkeys(tests, (directory, said.group(1)))
                divided = (parts or {}).get((crate, program))
                if not wrong and with_logs and divided:
                    wrong = program_parts.problem(path, head, tests, divided, read_run_log)
                elif not wrong and with_logs:
                    log = os.path.join(os.path.dirname(path), "logs", os.path.basename(path)[:-4] + ".libtest.log")
                    carried = re.search(r'\bresults ([0-9a-f]{64})\b', head)
                    if not os.path.isfile(log):
                        wrong = "RESULT WITHOUT LIBTEST'S OWN FILE"
                    else:
                        with open(log, "rb") as handle:
                            data = handle.read()
                        ran_states = read_run_log(data.decode(errors="replace"))
                        if not carried or carried.group(1) != hashlib.sha256(data).hexdigest():
                            wrong = "RESULT DOES NOT CARRY THE DIGEST OF LIBTEST'S OWN FILE"
                        elif any(state != ran_states.get(test, "fail") for test, state in tests.items()):
                            wrong = "RESULT DIFFERS FROM LIBTEST'S OWN FILE"
                if not wrong and with_logs and (crate, program) in RELEASE_MEASUREMENTS:
                    wrong = measurement_problem(path, head, (crate, program), tests, commit, tree, data)
                if wrong:
                    problems.append(f"{wrong}\t{crate}\t{program}\t{where}")
                    continue
            if (crate, program) in out:
                raise SystemExit(f"{path}: second result file for {word}")
            out[(crate, program)] = tests
    if commit is not None and assigned is not None:
        cloud_machines.join_spread(directories, commit, tree, not_before, assigned, parts or {}, cloud_machines.part_places(repo) if repo else {},
                                   read_run_log, JUDGED, problems, out, origin, records)
    if commit is not None and assigned is not None and repo:
        cloud_machines.apply_repeats(repo, directories, commit, tree, out, origin, read_run_log, problems,
                                     notices if notices is not None else [])
    return out


def result_of(results, crate, program):
    return results.get((crate, program))


# evidence inventory -> programs it mentions as a file path (an input). Filled by named(); printed by
# --list-naming so that reviewers can see exactly which mentions the check does not count as claims.
INPUT_ONLY = collections.defaultdict(set)


def named(repo, results):
    """Returns (named programs, named tests, unresolved names).
    named programs: (crate, program) -> {naming file: {"path", "--test", "name"}}
    named tests: ((crate, program), test) -> {naming file}; resolved through the result files' listings
    unresolved: (what, name) -> {naming file}"""
    known = programs(repo)
    by_name = collections.defaultdict(list)
    for key in known:
        by_name[key[1]].append(key)
    full, last = collections.defaultdict(set), collections.defaultdict(set)
    for key in known:
        for test in result_of(results, *key) or {}:
            full[test].add(key)
            last[test.split("::")[-1]].add((key, test))
    source_tests = set()
    pattern = re.compile(r'#\[(?:tokio::)?test[^\]]*\](?:\s*#\[[^\]]*\])*\s*(?:pub\s+)?(?:async\s+)?fn\s+([a-z0-9_]+)', re.S)
    for path in glob.glob(os.path.join(repo, "crates", "**", "*.rs"), recursive=True):
        source_tests.update(pattern.findall(_read(path)))

    INPUT_ONLY.clear()
    named_programs = collections.defaultdict(lambda: collections.defaultdict(set))
    named_tests = collections.defaultdict(set)
    unresolved = collections.defaultdict(set)
    for rel in naming_files(repo):
        text = _read(os.path.join(repo, rel))
        here = set()
        for crate_dir, stem in TESTFILE.findall(text):
            keys = [k for k in by_name.get(stem, []) if known[k].startswith(f"crates/{crate_dir}/")]
            for key in keys:
                # A file path in an evidence inventory is a list of inputs (a digest), not a claim that the
                # program ran. Anywhere else, and with a command, a status or a test name, it is a claim.
                if rel.startswith("docs/evidence/"):
                    INPUT_ONLY[rel].add(key)
                else:
                    named_programs[key][rel].add("path")
                here.add(key)
            if not keys and not os.path.isdir(os.path.join(repo, "crates", crate_dir, "tests", stem)):
                unresolved[("test file that does not exist", f"crates/{crate_dir}/tests/{stem}.rs")].add(rel)
        for stem in DASHTEST.findall(text):
            for key in by_name.get(stem, []):
                named_programs[key][rel].add("--test")
                here.add(key)
        # A bare name is looked for outside the file paths, which were judged above.
        tokens = set(TOKEN.findall(TESTFILE.sub(" ", text)))
        for token in tokens:
            if "::" not in token and token != "lib" and "_" in token and len(token) >= 10:
                for key in by_name.get(token, []):
                    named_programs[key][rel].add("name")
                    here.add(key)
        for token in tokens:
            hits = set()
            if token in full and ("::" in token or (len(token) >= 20 and "_" in token)):
                hits |= {(key, token) for key in full[token]}
            head, _, rest = token.partition("::")
            if rest and head in by_name and rest in full:
                hits |= {(key, rest) for key in full[rest] if key[1] == head}
            tail = token.split("::")[-1]
            if not hits and len(tail) >= 20 and "_" in tail and tail in last:
                parts = token.split("::")
                for key, test in last[tail]:
                    if test.endswith(token) or "::" not in token or (parts[0] == key[1] and test.endswith("::".join(parts[1:]))):
                        hits.add((key, test))
            if hits:
                for hit in ({h for h in hits if h[0] in here} or hits):
                    named_tests[hit].add(rel)
            elif "::" not in token and len(token) >= 25 and token.count("_") >= 3 and token in source_tests:
                unresolved[("test in the sources that no result file lists", token)].add(rel)
    return named_programs, named_tests, unresolved


UNIT_TEST = re.compile(r'#\[(?:tokio::)?test[^\]]*\](?:\s*#\[[^\]]*\])*\s*(?:pub\s+)?(?:async\s+)?fn\s+([a-z0-9_]+)', re.S)


def named_libs(repo):
    """(crate, "lib") for each crate with a unit test that a naming file names. A unit test is named when
    the last part of a name in a naming file is a test function under the crate's src/, and the name is a
    path (has "::") or is at least ten characters with an underscore. Without this a crate's library is
    required only once a result file lists its tests, so a library nobody ran would go unjudged."""
    tails = collections.defaultdict(set)
    for path in naming_files(repo):
        for token in TOKEN.findall(TESTFILE.sub(" ", _read(os.path.join(repo, path)))):
            if "::" in token or (len(token) >= 10 and "_" in token):
                tails[token.split("::")[-1]].add(path)
    out = {}
    for (crate, program), source in programs(repo).items():
        if program != "lib":
            continue
        root = os.path.join(repo, os.path.dirname(source))
        for path in glob.glob(os.path.join(root, "**", "*.rs"), recursive=True):
            hit = sorted(set(UNIT_TEST.findall(_read(path))) & set(tails))
            if hit:
                out[(crate, "lib")] = (hit[0], sorted(tails[hit[0]])[0])
                break
    return out


def selector_hits(tests, selector):
    return [t for t in tests if t == selector or t.endswith("::" + selector) or selector.endswith("::" + t)]


def exact_lists(repo):
    """The exact names that the checkers themselves build: (where, program, selector). Each must resolve to
    exactly one listed test; a name matching no listing would otherwise be dropped in silence."""
    out = []
    module = os.path.join(repo, "scripts", "lib", "replacement_checks.py")
    if os.path.exists(module):
        sys.path.insert(0, os.path.join(repo, "scripts"))
        try:
            spec = importlib.util.spec_from_file_location("lib.replacement_checks", module)
            checks = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(checks)
            plan, _children = checks.schedule()
        finally:
            sys.path.pop(0)
        for program, names in sorted(plan.items()):
            out += [("scripts/lib/replacement_checks.py schedule()", program, name) for name in names]
    inventory = os.path.join(repo, "docs", "evidence", "gate-6", "final-system-verification-inventory.json")
    if os.path.exists(inventory):
        def walk(node):
            if isinstance(node, dict):
                if isinstance(node.get("target"), str) and isinstance(node.get("cases"), list):
                    out.extend(("docs/evidence/gate-6/final-system-verification-inventory.json", node["target"], case)
                               for case in node["cases"] if isinstance(case, str))
                for value in node.values():
                    walk(value)
            elif isinstance(node, list):
                for value in node:
                    walk(value)
        walk(json.loads(_read(inventory)))
    return out


def read_exceptions(path):
    """crate, program, test or *, kind, reason, owner, tracked at, signed by. The file is committed and read
    by the reviewers; no run writes it.
    not-evidence: a whole program only (*), so it cannot hide one red test of a program that is evidence;
      `signed by` names both validators.
    known-red: one test, never *, so a new red test in the program still fails; `tracked at` says where the
      repair is followed (a page entry or a table line). It never passes a run made with --final.
    ignored-by-design: one test, never *; `tracked at` is the path of the dedicated log of the run in which
      the test does run. With --final that log must show the test passing on this commit.
    ignored-not-evidence: one test, never *, that the source marks #[ignore] and that NO naming file names
      (a load or soak test, one that needs a carrier, a provider or hardware); the reason says which, and
      `tracked at` is the file and line of the #[ignore]. It passes the final run. On a test that is named
      as evidence it fails: that test needs ignored-by-design and its log. An ignored test of a required
      program with no line at all fails, so switching a red test off cannot turn the run green.
    not-run-since-migration: a whole program (*) or one test that the owner's decision takes out of the
      confirming run. It needs the owner's and both validators' signatures, `tracked at` is the page
      NOT_RUN_PAGE, and the page must hold the program's name and, for one test, the test's name. Its
      line reads "NOT RUN", never passed. A test with such a line that passes fails the run: it is
      evidence again and the line goes. For a program of MUST_RUN only one test can have such a line, and
      only when its reason names covering tests that are required by name and pass (covering_problem).
    no-fault-fails-it: one test, never *, that no planted fault could make fail. It runs and may pass,
      and is printed as not evidence. Same signatures and page."""
    out = {}
    if not path or not os.path.exists(path):
        return out
    for number, line in enumerate(_read(path).splitlines(), 1):
        if not line.strip() or line.startswith("#") or line.startswith("crate\t"):
            continue
        cols = line.split("\t")
        if len(cols) != 8 or cols[3] not in KINDS or not all(c.strip() for c in cols[:7]):
            raise SystemExit(f"{path}:{number}: an exception needs crate, program, test or *, one of {KINDS}, "
                             "a reason, an owner, where it is tracked, and who signed")
        if any("FILL IN" in c for c in cols):
            raise SystemExit(f"{path}:{number}: a drafted line still says FILL IN")
        if cols[3] == "accepted-red-at":
            if cols[2] == "*" or not LIMIT.fullmatch(cols[4].split(";")[0].strip()) or not red_at(cols[4]):
                raise SystemExit(f"{path}:{number}: accepted-red-at names one test and reads: accepted limit in "
                                 "docs/releases/<page>.md: \"<sentence>\"; red only with '<words>' at <file>.rs:<line>; why")
            if not all(s in cols[7].lower() for s in NOT_RUN_SIGNERS) or not OWNER_SIGNED.search(cols[7].lower()):
                raise SystemExit(f"{path}:{number}: accepted-red-at needs these signatures: {NOT_RUN_SIGNERS}, "
                                 "the owner's as 'owner YYYY-MM-DD <where the owner said it>'")
        if cols[3] in ("not-run-since-migration", "no-fault-fails-it"):
            if cols[3] == "no-fault-fails-it" and cols[2] == "*":
                raise SystemExit(f"{path}:{number}: no-fault-fails-it names one test, never *")
            if cols[6] != NOT_RUN_PAGE:
                raise SystemExit(f"{path}:{number}: {cols[3]} is tracked at {NOT_RUN_PAGE}")
            if not all(s in cols[7].lower() for s in NOT_RUN_SIGNERS):
                raise SystemExit(f"{path}:{number}: {cols[3]} needs these signatures: {NOT_RUN_SIGNERS}")
            if not OWNER_SIGNED.search(cols[7].lower()):
                raise SystemExit(f"{path}:{number}: the owner's signature reads 'owner YYYY-MM-DD <where the owner said it>'")
        elif (cols[3] == "not-evidence") != (cols[2] == "*"):
            raise SystemExit(f"{path}:{number}: not-evidence is for a whole program (*); {cols[3]} names one test, never *")
        if cols[3] == "not-evidence" and not all(s in cols[7].lower() for s in SIGNERS):
            raise SystemExit(f"{path}:{number}: not-evidence needs both signatures: {SIGNERS}")
        if (cols[0], cols[1], cols[2]) in out:
            raise SystemExit(f"{path}:{number}: second exception for the same name")
        out[(cols[0], cols[1], cols[2])] = (cols[3], cols[4], cols[5], cols[6], cols[7])
    return out


def read_run_log(text):
    """test -> state from the file libtest writes with --logfile: one line per test, "ok NAME",
    "failed NAME", "ignored NAME", with a reason after a colon for some ("ignored: why NAME"). A failed
    should_panic test takes several lines; the name ends the last one. Output of the tests never
    reaches this file, so a line cannot be split by it."""
    out, state = {}, None
    for line in text.splitlines():
        word = line.split(" ", 1)[0].rstrip(":")
        if word in ("ok", "failed", "ignored", "bench") and not line.startswith(" "):
            state = {"ok": "pass", "failed": "fail", "ignored": "ignored", "bench": "ignored"}[word]
        if state and " " in line:
            name = line.rsplit(" ", 1)[1]
            if TOKEN.fullmatch(name):
                out.setdefault(name, state)
    return out


def dedicated_log_shows(text, test, commit, tree):
    """None when the dedicated log of an ignored-by-design test proves that this test passed on this
    commit, else what is missing. The log names the commit and the tree in full and holds the test's
    own passing line, as cargo prints it ("test NAME ... ok") or as --logfile writes it ("ok NAME").
    Any failing line for the test spoils it."""
    if not commit or commit not in text or not tree or tree not in text:
        return "the dedicated log does not name this commit and tree"
    name = re.escape(test)
    if re.search(rf'^(?:test {name}(?: - should panic)? \.\.\. FAILED|failed(?::.*)? {name})\s*$', text, re.M):
        return "the dedicated log holds a failing line for this test"
    if not re.search(rf'^(?:test {name}(?: - should panic)? \.\.\. ok|ok {name})\s*$', text, re.M):
        return "the dedicated log does not hold this test's own passing line"
    return None


def judge(repo, results, exceptions, exact=None, problems=(), final=False, log_root=None, commit=None, tree=None,
          single_guest=False, run_output=None):
    """Lines to print and the failures among them."""
    named_programs, named_tests, unresolved = named(repo, results)
    libraries = named_libs(repo)
    required = set(named_programs) | {key for key, _ in named_tests} | set(libraries) | (set(must_run(repo) or ()) & set(programs(repo)))
    lines, failures, used = list(problems), list(problems), set()
    by_name = collections.defaultdict(list)
    for key in programs(repo):
        by_name[key[1]].append(key)
    for where, program, selector in (exact_lists(repo) if exact is None else exact):
        keys = by_name.get(program, [])
        if not keys:
            lines.append(f"NAME MISSING\t{program}\t{selector}\tno such program in crates/\t{where}")
            failures.append(lines[-1])
            continue
        required.update(keys)
        listed = [(key, results[key]) for key in keys if key in results]
        hits = [(key, test) for key, tests in listed for test in selector_hits(tests, selector)]
        if len(hits) == 1:
            named_tests[hits[0]].add(where)
        elif listed:
            what = "not in the binary's listing" if not hits else f"{len(hits)} tests match"
            lines.append(f"NAME MISSING\t{program}\t{selector}\t{what}\t{where}")
            failures.append(lines[-1])

    if required_by_name(repo) is None:
        lines.append(f"REQUIRED LIST MISSING\t{REQUIRED_BY_NAME}\twithout it nothing holds the tests that replace older ones")
        failures.append(lines[-1])
    for crate, program, selector, _reason in required_by_name(repo) or ():
        key, head = (crate, program), f"REQUIRED TEST\t{crate}\t{program}\t{selector}\t"
        if key not in programs(repo):
            wrong = "no such program in crates/"
        else:
            required.add(key)
            tests = results.get(key)
            whole = exceptions.get((crate, program, "*"))
            hits = selector_hits(tests, selector) if tests is not None else []
            if whole:
                wrong = f"its program is taken out by a {whole[0]} line"
            elif tests is None:
                wrong = "its program has no result file"
            elif len(hits) != 1:
                wrong = "not in the binary's listing" if not hits else f"{len(hits)} tests match"
            elif (crate, program, hits[0]) in exceptions:
                wrong = f"a {exceptions[(crate, program, hits[0])][0]} line excuses it; a required test takes no exception"
            elif tests[hits[0]] != "pass":
                wrong = "red" if tests[hits[0]] == "fail" else "ignored, so it did not run"
            else:
                wrong = None
                named_tests[(key, hits[0])].add(REQUIRED_BY_NAME)
        lines.append(head + (wrong or "pass") + f"\t{REQUIRED_BY_NAME}")
        if wrong:
            failures.append(lines[-1])

    if single_guest:
        from . import single_guest_scope
        if not final:
            raise SystemExit("Linux guest scope requires final verification")
        issues = single_guest_scope.check(repo, results, named_tests, exceptions)
        lines.extend(issues)
        failures.extend(issues)

    def exception(crate, program, test):
        key = (crate, program, test)
        if key in exceptions:
            used.add(key)
            return exceptions[key]
        return None

    page = os.path.join(repo, NOT_RUN_PAGE)
    page = _read(page) if os.path.isfile(page) else ""

    def on_page(crate, program, test):
        """A line of the two owner-decided kinds counts only when the page names what it takes out."""
        missing = [name for name in (program, None if test == "*" else test.rsplit("::", 1)[-1])
                   if name and f"`{name}`" not in page]
        if missing or NOT_RUN_WORDS not in page:
            lines.append(f"EXCEPTION NOT ON THE PAGE\t{crate}\t{program}\t{test}\t{NOT_RUN_PAGE} must name it "
                         f"and say \"{NOT_RUN_WORDS}\"")
            failures.append(lines[-1])

    for crate, program in sorted(required):
        tests = result_of(results, crate, program)
        whole = exceptions.get((crate, program, "*"))
        if whole and whole[0] == "not-run-since-migration":
            used.add((crate, program, "*"))
            on_page(crate, program, "*")
            ran = collections.Counter((tests or {}).values())
            lines.append(f"PROGRAM NOT RUN since the migration\t{crate}\t{program}\t{NOT_RUN_WORDS}"
                         + (f"\t(a result file is here: {ran['pass']} pass / {ran['fail']} fail; it is not counted)" if tests else ""))
            for script in checkers_naming(repo, crate, program):
                lines.append(f"CHECKER NOT EVIDENCE\t{script}\t{crate}\t{program}\tit names a program not run since the "
                             "migration: whatever this script reported, it proves nothing about that program today")
            for key in sorted(exceptions):
                if key[:2] == (crate, program) and key[2] != "*":
                    used.add(key)
                    lines.append(f"EXCEPTION UNUSED\t{crate}\t{program}\t{key[2]}\tthe program is taken out as a whole")
                    failures.append(lines[-1])
            continue
        if exception(crate, program, "*"):
            lines.append(f"PROGRAM excepted as not-evidence\t{crate}\t{program}\tsigned: {exceptions[(crate, program, '*')][4]}")
            for key in sorted(exceptions):
                if key[:2] == (crate, program) and key[2] != "*":
                    used.add(key)
                    lines.append(f"EXCEPTION UNUSED\t{crate}\t{program}\t{key[2]}\tthe program is excepted as a whole")
                    failures.append(lines[-1])
            continue
        if tests is None:
            why = "no result file"
            if (crate, program) in libraries and (crate, program) not in named_programs:
                why += "; its unit test {} is named in {}".format(*libraries[(crate, program)])
            lines.append(f"PROGRAM MISSING\t{crate}\t{program}\t{why}")
            failures.append(lines[-1])
            continue
        count = collections.Counter(tests.values())
        state = "ok"
        if count["pass"] + count["fail"] == 0:
            # A program in which no test ran never counts as passed. With an exception for every test it
            # reads "not run here", and each exception names the log of the run in which the test does run.
            state = "NO TEST RAN"
            kinds = [exceptions.get((crate, program, t), ("",))[0] for t in tests]
            if tests and "ignored-by-design" in kinds and set(kinds) <= {"ignored-by-design", "ignored-not-evidence"}:
                state = "not run here"
        lines.append(f"PROGRAM {state}\t{crate}\t{program}\t{count['pass']} pass / {count['fail']} fail / {count['ignored']} ignored")
        if state == "NO TEST RAN":
            failures.append(lines[-1])
        for test in sorted(tests):
            got, found = tests[test], exception(crate, program, test)
            kind = found[0] if found else None
            wanted = {"fail": "known-red", "ignored": "ignored-by-design"}.get(got)
            if (single_guest and (crate, program) == single_guest_scope.RETIREMENT
                    and test == single_guest_scope.LOAD and got == "ignored" and kind is None):
                lines.append(f"NOT RUN ON LINUX\t{crate}\t{program}\t{test}\tmacOS ARM64 load profile")
            elif kind == "accepted-red-at":
                why = limit_problem(repo, found[1], found[4])
                words, file, place = red_at(found[1])
                if why is None and got == "fail":
                    why = red_at_problem(run_output(crate, program) if run_output else None, test, words, file, place)
                elif why is None and got == "ignored":
                    why = "it is ignored, so it did not run"
                if why:
                    lines.append(f"EVIDENCE {'RED' if got == 'fail' else 'NOT COUNTED'}\t{crate}\t{program}\t{test}\t"
                                 f"its accepted-red-at line does not cover this: {why}")
                    failures.append(lines[-1])
                elif got == "fail":
                    lines.append(f"EVIDENCE RED AS THE ACCEPTED LIMIT\t{crate}\t{program}\t{test}\tat {file}:{place}\t{found[1].split(';')[0]}")
                else:
                    lines.append(f"EVIDENCE pass\t{crate}\t{program}\t{test}\tgreen in this run; its accepted-red-at line was not needed")
            elif kind == "no-fault-fails-it":
                on_page(crate, program, test)
                if got == "pass":
                    lines.append(f"PASS, NOT EVIDENCE (no planted fault makes it fail)\t{crate}\t{program}\t{test}")
                else:
                    lines.append(f"EVIDENCE {'RED' if got == 'fail' else 'NOT RUN (ignored)'}\t{crate}\t{program}\t{test}"
                                 "\tno-fault-fails-it is for a test that passes")
                    failures.append(lines[-1])
            elif kind == "not-run-since-migration" and got != "pass":
                on_page(crate, program, test)
                lines.append(f"EVIDENCE NOT RUN since the migration\t{crate}\t{program}\t{test}\t{NOT_RUN_WORDS}"
                             + ("\t(red here; not counted)" if got == "fail" else ""))
            elif got == "pass" and kind is None:
                if ((crate, program), test) in named_tests:
                    lines.append(f"EVIDENCE pass\t{crate}\t{program}\t{test}")
            elif got == "pass":
                lines.append(f"EVIDENCE pass BUT EXCEPTED AS {kind}\t{crate}\t{program}\t{test}\tremove the exception")
                failures.append(lines[-1])
            elif got == "ignored" and kind == "ignored-not-evidence":
                if ((crate, program), test) in named_tests:
                    lines.append(f"EVIDENCE NOT RUN (ignored)\t{crate}\t{program}\t{test}\texcepted as ignored-not-evidence, "
                                 f"but named in {sorted(named_tests[((crate, program), test)])[0]}: it needs ignored-by-design and its log")
                    failures.append(lines[-1])
                else:
                    lines.append(f"IGNORED, not evidence\t{crate}\t{program}\t{test}\t{found[1]}")
            elif kind != wanted:
                lines.append(f"EVIDENCE {'RED' if got == 'fail' else 'NOT RUN (ignored)'}\t{crate}\t{program}\t{test}")
                failures.append(lines[-1])
            elif kind == "known-red":
                lines.append(f"EVIDENCE RED, excepted as known-red\t{crate}\t{program}\t{test}\ttracked at: {found[3]}")
                if final:
                    failures.append(lines[-1] + "\ta known-red test never passes the final run")
            else:
                log = found[3] if os.path.isabs(found[3]) else os.path.join(log_root or repo, found[3])
                lines.append(f"EVIDENCE not run here, excepted as ignored-by-design\t{crate}\t{program}\t{test}\tits log: {found[3]}")
                if final and not os.path.isfile(log):
                    failures.append(lines[-1] + "\tthe dedicated log does not exist")
                elif final:
                    missing = dedicated_log_shows(_read(log), test, commit, tree)
                    if missing:
                        failures.append(lines[-1] + "\t" + missing)
    if must_run(repo) is None:
        lines.append(f"MUST RUN LIST MISSING\t{MUST_RUN}\twithout it nothing guards the programs of the confirming run")
        failures.append(lines[-1])
    for crate, program in must_run(repo) or ():
        for key in sorted(exceptions):
            if key[:2] == (crate, program) and key[2] != "*" and exceptions[key][0] in ("known-red", "not-run-since-migration", "no-fault-fails-it"):
                why = ""
                if exceptions[key][0] == "not-run-since-migration":
                    if exceptions[key][1].startswith("accepted limit in "):
                        why = limit_problem(repo, exceptions[key][1], exceptions[key][4])
                        if why is None:
                            lines.append(f"ACCEPTED LIMIT\t{crate}\t{program}\t{key[2]}\t{exceptions[key][1]}")
                            continue
                        lines.append(f"MUST RUN\t{crate}\t{program}\t{key[2]}\t{MUST_RUN} names the program; "
                                     f"a not-run-since-migration line may not excuse a test of it: {why}")
                        failures.append(lines[-1])
                        continue
                    why = covering_problem(repo, results, exceptions, exceptions[key][1])
                    if why is None:
                        lines.append(f"RETIRED TEST\t{crate}\t{program}\t{key[2]}\t{exceptions[key][1]}")
                        continue
                    why = ": " + why
                lines.append(f"MUST RUN\t{crate}\t{program}\t{key[2]}\t{MUST_RUN} names the program; a {exceptions[key][0]} line "
                             f"may not excuse a test of it{why}")
                failures.append(lines[-1])
        whole = exceptions.get((crate, program, "*"))
        if whole and whole[0] in ("not-evidence", "not-run-since-migration"):
            lines.append(f"MUST RUN\t{crate}\t{program}\t{MUST_RUN} names it; a {whole[0]} line may not take it out")
            failures.append(lines[-1])
        elif result_of(results, crate, program) is None:
            lines.append(f"MUST RUN\t{crate}\t{program}\t{MUST_RUN} names it and it has no result file")
            failures.append(lines[-1])
    for (what, name), sources in sorted(unresolved.items()):
        lines.append(f"NAME UNRESOLVED\t{what}\t{name}\t{sorted(sources)[0]}")
        failures.append(lines[-1])
    for key in sorted(set(exceptions) - used):
        lines.append(f"EXCEPTION UNUSED\t{key[0]}\t{key[1]}\t{key[2]}\tremove the exception")
        failures.append(lines[-1])
    return lines, failures, len(required), len(named_tests)


IGNORE = re.compile(r'#\[ignore(?:\s*=\s*"((?:[^"\\]|\\.)*)")?\s*\](?:\s*#\[[^\]]*\])*\s*(?:pub\s+)?(?:async\s+)?fn\s+([a-z0-9_]+)', re.S)


def draft_ignored(repo, results, exceptions):
    """Lines a reviewer may copy into the exceptions file: every ignored test of a required program that
    has no exception and that no naming file names, with the reason and place of its #[ignore] in the
    crate's sources. A test whose #[ignore] is not found, or found more than once, says so in the reason
    column and must be filled in by hand. Nothing is written anywhere."""
    named_programs, named_tests, _ = named(repo, results)
    required = set(named_programs) | {key for key, _ in named_tests} | set(named_libs(repo))
    known = programs(repo)
    out = []
    for crate, program in sorted(required & set(results)):
        root = os.path.join(repo, os.path.dirname(os.path.dirname(known[(crate, program)])) if program != "lib"
                            else os.path.join(repo, os.path.dirname(known[(crate, program)])))
        places = collections.defaultdict(list)
        for path in glob.glob(os.path.join(root, "tests" if program != "lib" else "", "**", "*.rs"), recursive=True):
            text = _read(path)
            for found in IGNORE.finditer(text):
                places[found.group(2)].append((found.group(1) or "no reason in the source",
                                               f"{os.path.relpath(path, repo)}:{text.count(chr(10), 0, found.start()) + 1}"))
        for test, state in sorted(results[(crate, program)].items()):
            if state != "ignored" or (crate, program, test) in exceptions or ((crate, program), test) in named_tests:
                continue
            hits = places.get(test.split("::")[-1], [])
            reason, where = hits[0] if len(hits) == 1 else (f"FILL IN: {len(hits)} #[ignore] found for this name", "FILL IN")
            out.append("\t".join((crate, program, test, "ignored-not-evidence", reason, "FILL IN: owner", where, "")))
    return out


def naming_report(repo, results):
    """One line per naming file: its kind, the programs it claims, the programs it lists only as inputs."""
    named_programs, named_tests, _ = named(repo, results)
    claims = collections.Counter()
    for sources in named_programs.values():
        for rel in sources:
            claims[rel] += 1
    tests = collections.Counter()
    for sources in named_tests.values():
        for rel in sources:
            tests[rel] += 1
    out = []
    for rel in naming_files(repo):
        out.append(f"{rel}\t{claims[rel]} programs claimed\t{tests[rel]} tests named\t{len(INPUT_ONLY.get(rel, ()))} programs only as an input path")
    return out
