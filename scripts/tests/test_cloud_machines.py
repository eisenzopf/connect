"""Cloud machines in the confirming run: the machine's record, one program spread over machines, and the
one repeat of a red test that judges a time. Synthetic; no build."""
import contextlib
import hashlib
import importlib.util
import io
import json
import os
import shlex
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import cloud_machines, confirming_places, named_evidence, program_parts

spec = importlib.util.spec_from_file_location("runner_cloud", SCRIPTS / "run-named-evidence.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
COMMIT, TREE = "1" * 40, "2" * 40
KEY, PLAIN = ("connect-server", "gate9_sample_program"), ("connect-store", "gate9_plain")
NAME = "--".join(KEY)
ROWS = [("one", ["a::"]), ("two", ["--skip", "a::"])]
PLACES = {"one": "cloud-01", "two": "cloud-02"}
PROGRAM = '''#!%s
import os, sys
TESTS = {"a::first": "ok", "a::second": "ignored", "b::third": "ok", "c::fourth": "ok"}
TESTS.update({name: "ok" for name in os.environ.get("MORE", "").split()})
args, skip, keep, log = sys.argv[1:], [], [], None
while args:
    word = args.pop(0)
    if word == "--skip": skip.append(args.pop(0))
    elif word == "--logfile": log = args.pop(0)
    elif not word.startswith("-"): keep.append(word)
names = [n for n in TESTS if (not keep or any(k in n for k in keep)) and not any(s in n for s in skip)]
if "--list" in sys.argv:
    print("".join(n + ": test\\n" for n in names)); sys.exit()
plan, bad = os.environ.get("PLAN", ""), False
with open(log, "w") as out:
    for n in names:
        state = "failed" if plan == "fail " + n else TESTS[n]
        bad |= state == "failed"
        out.write(state + " " + n + "\\n")
sys.exit(101 if bad else 0)
''' % sys.executable


class Cloud(unittest.TestCase):
    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = Path(held.name)
        self.repo = self.root / "repo"
        (self.repo / "scripts" / "fixtures").mkdir(parents=True)
        (self.repo / cloud_machines.PART_PLACES).write_text("".join(f"{NAME}\t{part}\t{place}\n" for part, place in PLACES.items()))
        (self.repo / cloud_machines.TIMED).write_text(f"{NAME}\tthird\n{'--'.join(PLAIN)}\tslow\n")
        self.assigned = {KEY: cloud_machines.SPREAD, PLAIN: "cloud-03"}
        # The tests stand in for the user and the machine, so they pass as root and where no compiler is installed.
        stand_in = {"arch": "x86_64", "system": "Ubuntu 24.04", "kernel": "6.8.0", "processor": "a processor", "machine_type": "a machine",
                    "cores": 8, "memory_kb": 1, "rustc": "rustc 1.0.0", "cargo": "cargo 1.0.0", "uid": 1000, "user": "runner",
                    "decoder_setting": "", "decoder": ""}
        for name, value in (("user_id", lambda: 1000), ("facts", lambda: dict(stand_in))):
            held = patch.object(cloud_machines, name, value)
            held.start()
            self.addCleanup(held.stop)

    def machine(self, place, parts=(), plan="", more="", threads=1):
        """One machine's folder: its record, and its parts of the spread program run by the runner's own code."""
        out = self.root / place
        (out / "logs").mkdir(parents=True)
        binary = out / "program"
        binary.write_text(PROGRAM)
        binary.chmod(0o755)
        with patch.dict(os.environ, cloud_machines.build_environment(place)):
            record = cloud_machines.begin(str(out), place, COMMIT, TREE, threads)
        if parts:
            cloud_machines.built(record, NAME, self.build(*KEY))
        env = dict(os.environ, PLAN=plan, MORE=more)
        if parts:
            listed = runner.test_names(str(binary), [], str(out), env)
            real = runner.subprocess.Popen
            swap = lambda what, **kw: real([str(binary), *what[what.index("--") + 1:]] if what[0] == "cargo" else what, **kw)
            with patch.object(runner.subprocess, "Popen", swap), contextlib.redirect_stdout(io.StringIO()):
                self.green = runner.run_spread(NAME, list(parts), ROWS, runner.command(*KEY, 1), str(binary), listed,
                                               lambda limit, digest, part: f"# {NAME}{part} {digest}\n",
                                               {f"{NAME}.{part}": 60 for part, _ in ROWS}, str(out), env, str(out), (COMMIT, TREE, place))[0]
        cloud_machines.finish(str(out), record, True)
        return out

    def seal(self, out):
        """Writes the record again, as the runner does at its end, after a test put a result file there."""
        record = json.loads((out / cloud_machines.RECORD).read_text())
        for result in out.glob("*.tsv"):
            cloud_machines.built(record, result.stem, self.build(*result.stem.rsplit("--", 1)))
        cloud_machines.finish(str(out), record, True)

    def build(self, crate, program):
        """The cargo command with which the runner builds a program."""
        run = runner.command(crate, program, 1)
        return run[:run.index("--")] + ["--no-run", "--message-format=json"]

    def final(self, folders, **more):
        problems, notices = [], []
        read = named_evidence.read_results([str(folder) for folder in folders], COMMIT, TREE, None, problems, with_logs=True,
                                           assigned=self.assigned, parts={KEY: ROWS}, repo=str(self.repo), notices=notices, **more)
        return read, [line.split("\t")[0] for line in problems], notices

    def plain(self, out, place, state="pass", built=True, test="m::slow"):
        log = ("ok " if state == "pass" else "failed ") + test + "\n"
        (out / "logs" / f"{'--'.join(PLAIN)}.libtest.log").write_text(log)
        text = runner.result_file(*PLAIN, COMMIT, TREE, [test], {test: state}, "cargo test", hashlib.sha256(log.encode()).hexdigest(),
                                  place, built=f"program {'a' * 64} bytes 10 stack not-set " if built else "")
        (out / f"{'--'.join(PLAIN)}.tsv").write_text(text)
        self.seal(out)

    def test_parts_from_their_machines_are_one_result(self):
        one, two = self.machine("cloud-01", ["one"]), self.machine("cloud-02", ["two"])
        read, problems, _ = self.final([one, two])
        self.assertEqual(problems, [])
        self.assertEqual(read[KEY], {"a::first": "pass", "a::second": "ignored", "b::third": "pass", "c::fourth": "pass"})
        self.assertEqual(sorted(path.name for path in one.glob("*.part")), [f"{NAME}.one.part"])
        head = (two / f"{NAME}.two.part").read_text().splitlines()[0]
        self.assertRegex(head, r" program [0-9a-f]{64} bytes \d+ stack \S+ exit 0 .* place cloud-02 arch \S+ command cargo test ")
        # One machine's part alone is not the program.
        read, problems, _ = self.final([one])
        self.assertEqual((read, problems), ({}, ["SPREAD PROGRAM WITHOUT EXACTLY ONE FILE FOR EACH COMMITTED PART"]))

    def test_a_red_test_in_a_part_is_red_in_the_result(self):
        one, two = self.machine("cloud-01", ["one"]), self.machine("cloud-02", ["two"], plan="fail b::third")
        self.assertFalse(self.green)
        read, problems, _ = self.final([one, two])
        self.assertEqual((problems, read[KEY]["b::third"], read[KEY]["c::fourth"]), ([], "fail", "pass"))
        part = two / f"{NAME}.two.part"
        part.write_text(part.read_text().replace("b::third\tfail", "b::third\tpass"))
        self.seal(two)
        self.assertEqual(self.final([one, two])[1], ["PART DIFFERS FROM LIBTEST'S OWN FILE"])

    def test_a_part_from_another_machine_or_another_list_is_refused(self):
        one = self.machine("cloud-01", ["one"])
        moved = self.machine("cloud-09", ["two"])
        self.assertEqual(self.final([one, moved])[1], ["PART NOT FROM ITS PLACE (cloud-02)"])
        other = self.machine("cloud-02", ["two"], more="d::fifth")
        self.assertEqual(self.final([one, other])[1], ["THE MACHINES OF A SPREAD PROGRAM LIST DIFFERENT TESTS"])
        # A part file for a program that is not spread, and a result file where parts are due.
        self.assigned[KEY] = "cloud-01"
        self.assertEqual(self.final([one])[1], ["PART FILE OF A PROGRAM THAT IS NOT SPREAD"])

    def test_a_changed_or_missing_file_of_a_part_is_refused(self):
        one, two = self.machine("cloud-01", ["one"]), self.machine("cloud-02", ["two"])
        for leaf in ("two.list", "two.libtest.log", "whole.list"):
            path = two / "logs" / f"{NAME}.{leaf}"
            kept = path.read_bytes()
            path.unlink()
            self.assertEqual(self.final([one, two])[1], [f"PART WITHOUT ITS FILE ({leaf})"])
            path.write_bytes(kept + b"more\n")
            self.assertEqual(self.final([one, two])[1], [f"PART FILE CHANGED OR FROM ANOTHER RUN ({leaf})"])
            path.write_bytes(kept)
        self.assertEqual(self.final([one, two])[1], [])

    def test_a_place_never_runs_as_root_and_a_test_that_could_not_check_is_refused(self):
        with patch.object(cloud_machines, "user_id", return_value=0), self.assertRaises(SystemExit) as refused:
            cloud_machines.begin(str(self.root), "cloud-03", "1" * 40, "2" * 40, 1)
        self.assertIn("ordinary user", str(refused.exception))
        self.assertFalse((self.root / cloud_machines.RECORD).exists())
        logs = self.root / "logs"
        logs.mkdir(exist_ok=True)
        (logs / "a--b.log").write_text("NOT CHECKED: this user may write into a read-only folder\n")
        (logs / "a--b.build.log").write_text("warning: the text NOT CHECKED in a source line\n")
        (logs / "a--c.one.log").write_text("ok\n")
        self.assertEqual(cloud_machines.not_checked(str(self.root)), ["logs/a--b.log"])
        self.assertIn("cloud_machines.not_checked(directory)", (SCRIPTS / "check-named-evidence-ran.py").read_text())
        self.assertIn("cloud_machines.not_checked(args.out)", (SCRIPTS / "run-named-evidence.py").read_text())

    def test_a_cloud_result_needs_its_machine_record(self):
        out = self.machine("cloud-03")
        self.plain(out, "cloud-03")
        read, problems, _ = self.final([out])
        self.assertEqual((problems, read[PLAIN]), ([], {"m::slow": "pass"}))
        record = json.loads((out / cloud_machines.RECORD).read_text())
        self.assertEqual((record["tests_at_once"], record["clean_before"], record["clean_after"], record["finished"]), (1, True, True, True))
        self.assertTrue(all(record[name] for name in ("arch", "system", "kernel", "cores")))
        self.assertEqual(record["build"]["environment"], {"CARGO_INCREMENTAL": "0"})
        self.assertRegex(record["build"]["commands"]["--".join(PLAIN)], r"^cargo test --locked --offline --no-fail-fast -p \S+ .* --no-run --message-format=json$")

        def with_record(change):
            changed = dict(record)
            change(changed)
            (out / cloud_machines.RECORD).write_text(json.dumps(changed))
            found = self.final([out])[1]
            (out / cloud_machines.RECORD).write_text(json.dumps(record))
            return found
        for wrong, change in (
                ("MACHINE RECORD OF ANOTHER PLACE (cloud-04)", lambda r: r.update(place="cloud-04")),
                ("MACHINE RECORD OF ANOTHER COMMIT", lambda r: r.update(tree="3" * 40)),
                ("MACHINE RECORD OF A RUN THAT DID NOT END ON A CLEAN CHECKOUT", lambda r: r.update(clean_after=False)),
                ("MACHINE RECORD OF A RUN THAT DID NOT END ON A CLEAN CHECKOUT", lambda r: r.update(finished=False)),
                ("MACHINE RECORD OF MORE THAN ONE TEST AT ONCE", lambda r: r.update(tests_at_once=4)),
                ("MACHINE RECORD WITHOUT ITS MACHINE OR COMPILER", lambda r: r.update(rustc="")),
                ("MACHINE RECORD WITHOUT ITS BUILD SETTING", lambda r: r.pop("build")),
                ("MACHINE RECORD WITHOUT ITS BUILD SETTING", lambda r: r.update(build={"environment": {"CARGO_INCREMENTAL": "not set"}, "commands": {}})),
                # Every program with a result needs its own command: none, another program's alone, one that builds something else.
                ("MACHINE RECORD WITHOUT ITS BUILD SETTING", lambda r: r.update(build={"environment": {"CARGO_INCREMENTAL": "0"}, "commands": {}})),
                ("MACHINE RECORD WITHOUT ITS BUILD SETTING", lambda r: r.update(build={"environment": {"CARGO_INCREMENTAL": "0"}, "commands": {NAME: shlex.join(self.build(*KEY))}})),
                ("MACHINE RECORD WITHOUT ITS BUILD SETTING", lambda r: r.update(build={"environment": {"CARGO_INCREMENTAL": "0"}, "commands": {"--".join(PLAIN): "cargo build"}})),
                ("MACHINE RECORD WITHOUT ITS BUILD SETTING", lambda r: r.update(build={"environment": {"CARGO_INCREMENTAL": "0"}, "commands": {"--".join(PLAIN): shlex.join(self.build(*KEY))}})),
                ("MACHINE RECORD OF A RUN AS ROOT OR WITHOUT ITS USER", lambda r: r.update(uid=0)),
                ("MACHINE RECORD OF A RUN AS ROOT OR WITHOUT ITS USER", lambda r: r.pop("user")),
                ("MACHINE RECORD DOES NOT HOLD EXACTLY THIS FOLDER'S RESULT FILES", lambda r: r.update(files={}))):
            self.assertEqual(with_record(change), [wrong])
        (out / cloud_machines.RECORD).unlink()
        self.assertEqual(self.final([out])[1], ["CLOUD RESULT WITHOUT ITS MACHINE RECORD"])
        (out / cloud_machines.RECORD).write_text(json.dumps(record))
        # A result put beside the record afterwards, and one without its program file.
        result = out / f"{'--'.join(PLAIN)}.tsv"
        result.write_text(result.read_text().replace("listed 1 ", "listed 1  "))
        self.assertEqual(self.final([out])[1], ["MACHINE RECORD DOES NOT HOLD EXACTLY THIS FOLDER'S RESULT FILES"])
        self.plain(out, "cloud-03", built=False)
        self.assertEqual(self.final([out])[1], ["CLOUD RESULT WITHOUT ITS PROGRAM FILE AND STACK SETTING"])
        # A folder holds one run: the runner does not start a second one there.
        with self.assertRaises(SystemExit):
            cloud_machines.begin(str(out), "cloud-03", COMMIT, TREE, 1)

    def repeat(self, out, place, state, test="m::slow", name="--".join(PLAIN), arch="x86_64"):
        stem = cloud_machines.repeat_stem(str(out), name, place, test)
        log = ("ok " if state == "pass" else "failed ") + test + "\n"
        Path(stem + ".libtest.log").write_text(log)
        Path(stem + ".log").write_text("output\n")
        cloud_machines.add_repeat(str(out), {
            "program": name, "test": test, "place": place, "arch": arch, "os": "Linux", "commit": COMMIT, "tree": TREE,
            "program_sha256": "a" * 64, "state": state, "libtest": os.path.relpath(stem + ".libtest.log", out),
            "log": os.path.relpath(stem + ".log", out), "libtest_sha256": hashlib.sha256(log.encode()).hexdigest()})
        return Path(stem + ".libtest.log")

    def test_a_timed_red_counts_with_one_green_repeat_and_stays_red_in_its_file(self):
        out = self.machine("cloud-03")
        self.plain(out, "cloud-03", "fail")
        self.assertEqual(self.final([out])[0][PLAIN], {"m::slow": "fail"})
        log = self.repeat(out, "cloud-03", "pass")
        read, problems, notices = self.final([out])
        self.assertEqual((problems, read[PLAIN]), ([], {"m::slow": "pass"}))
        self.assertEqual([line.split("\t")[:4] for line in notices], [["TIMED TEST REPEATED", *PLAIN, "m::slow"]])
        self.assertIn("m::slow\tfail", (out / f"{'--'.join(PLAIN)}.tsv").read_text())
        # libtest's file of the repeat decides, not the record's word.
        log.write_text("failed m::slow\n")
        read, problems, _ = self.final([out])
        self.assertEqual((problems, read[PLAIN]["m::slow"]), (["REPEAT THAT DIFFERS FROM LIBTEST'S OWN FILE"], "fail"))
        log.write_text("ok m::slow\n")
        # A second repeat takes the first one's worth away.
        self.repeat(out, "cloud-03", "pass")
        read, problems, _ = self.final([out])
        self.assertEqual((problems, read[PLAIN]["m::slow"]),
                         (["A TEST REPEATED MORE THAN ONCE, OR IN A PLACE THAT IS NOT ITS MACHINE OR THE GUEST"], "fail"))

    def test_only_a_test_of_the_committed_list_is_repeated(self):
        out = self.machine("cloud-03")
        self.plain(out, "cloud-03", "fail", test="m::rights")
        self.repeat(out, "cloud-03", "pass", test="m::rights")
        read, problems, notices = self.final([out])
        self.assertEqual((problems, read[PLAIN], notices),
                         ([f"REPEAT OF A TEST THAT {cloud_machines.TIMED} DOES NOT NAME"], {"m::rights": "fail"}, []))
        self.assertTrue(cloud_machines.may_repeat(str(self.repo), *PLAIN, "m::slow"))
        self.assertFalse(cloud_machines.may_repeat(str(self.repo), *PLAIN, "slow::m"))
        self.assertFalse(cloud_machines.may_repeat(str(self.repo), *KEY, "m::slow"))

    def test_a_green_test_and_a_guest_result_are_never_repeated(self):
        out = self.machine("cloud-03")
        self.plain(out, "cloud-03", "pass")
        self.repeat(out, "cloud-03", "pass")
        self.assertEqual(self.final([out])[1], ["REPEAT OF A TEST THAT WAS NOT RED ON A CLOUD MACHINE"])

    def test_red_twice_on_its_machine_is_decided_alone_in_the_guest(self):
        out, guest = self.machine("cloud-03"), self.root / "guest-repeats"
        (guest / "logs").mkdir(parents=True)
        self.plain(out, "cloud-03", "fail")
        self.repeat(out, "cloud-03", "fail")
        read, problems, notices = self.final([out, guest])
        self.assertEqual((problems, read[PLAIN]["m::slow"], notices[0].split("\t")[0]), ([], "fail", "TIMED TEST RED AGAIN"))
        self.repeat(guest, "guest", "pass", arch="aarch64")
        read, problems, notices = self.final([out, guest])
        self.assertEqual((problems, read[PLAIN]["m::slow"], notices[0].split("\t")[0]), ([], "pass", "TIMED TEST DECIDED IN THE GUEST"))
        (guest / cloud_machines.REPEATS).unlink()
        self.repeat(guest, "guest", "fail", arch="aarch64")
        read, problems, notices = self.final([out, guest])
        self.assertEqual((problems, read[PLAIN]["m::slow"], notices[0].split("\t")[0]), ([], "fail", "TIMED TEST RED AGAIN"))
        # A deciding run that was not on ARM, and one for a test whose repeat was green.
        (guest / cloud_machines.REPEATS).unlink()
        self.repeat(guest, "guest", "pass", arch="x86_64")
        self.assertEqual(self.final([out, guest])[1], ["A DECIDING RUN THAT WAS NOT IN THE ARM LINUX GUEST"])
        (guest / cloud_machines.REPEATS).unlink()
        (out / cloud_machines.REPEATS).unlink()
        self.repeat(out, "cloud-03", "pass")
        self.repeat(guest, "guest", "pass", arch="aarch64")
        self.assertEqual(self.final([out, guest])[1], ["A RUN IN THE GUEST FOR A TEST WHOSE REPEAT WAS GREEN"])

    def test_the_rule_of_timed_tests_reads_the_tests_own_body(self):
        source = self.repo / "crates" / "x" / "tests"
        source.mkdir(parents=True)
        (source / "sample.rs").write_text('''
#[test]
fn judges() { let started = Instant::now(); work(); assert!(started.elapsed() < Duration::from_secs(1)); }
#[tokio::test(flavor = "multi_thread")]
async fn waits() { while started.elapsed() < limit { step().await; } assert_eq!(rights(), 403); }
#[test]
fn calls_a_helper() { helper_that_judges(); }
fn helper_that_judges() { assert!(started.elapsed() < LIMIT); }
mod a { #[test] fn twice() { assert!(t.elapsed() <= LIMIT); } }
mod b { #[test] fn twice() { assert_eq!(sound(), 1); } }
''')
        found = cloud_machines.timed_tests(str(self.repo), {("x", "sample"): "crates/x/tests/sample.rs"}, [("x", "sample")])
        self.assertEqual(found, {("x", "sample"): {"judges"}})

    def test_the_committed_files_follow_their_rules(self):
        repo = str(SCRIPTS.parent)
        assigned, divisions, known = named_evidence.places(repo), program_parts.read(repo), named_evidence.programs(repo)
        self.assertIsNone(cloud_machines.assignment_problem(assigned, divisions, cloud_machines.part_places(repo)))
        machines = {f"cloud-{number:02d}" for number in range(1, 14)}
        for key, place in assigned.items():
            rule = confirming_places.place_rule(repo, *key, known[key], key in divisions)
            self.assertTrue(place == rule if rule != "cloud" else place in machines, f"{'--'.join(key)}: {place}, rule {rule}")
        self.assertLess(set(confirming_places.ARM_ONLY), {key for key, place in assigned.items() if place == "guest"})
        bound = {key for key in assigned if any(confirming_places.bound_to_the_guest(repo, known[key]))}
        self.assertEqual({key for key, place in assigned.items() if place == "guest"}, set(confirming_places.ARM_ONLY + confirming_places.ORDINARY_USER + confirming_places.BUILT_BEFORE + confirming_places.SDK_STEP) | bound)
        self.assertIn(("connect-server", "gate6_replacement_video"), bound)
        used = set(assigned.values()) | {place for parts in cloud_machines.part_places(repo).values() for place in parts.values()}
        self.assertEqual(used, machines | {"guest", "spread"})
        rule = cloud_machines.timed_tests(repo, known, [key for key, place in assigned.items() if place != "guest"])
        self.assertEqual((SCRIPTS / "fixtures" / "confirming-run-timed-tests.tsv").read_text(), cloud_machines.timed_text(rule))
        self.assertFalse({key for key in cloud_machines.timed_list(repo) if assigned[key] == "guest"})
        # What disagrees is said, not guessed.
        self.assertIn("no committed parts", cloud_machines.assignment_problem({KEY: "spread"}, {}, {}))
        self.assertIn("not the place spread", cloud_machines.assignment_problem({KEY: "guest"}, {KEY: ROWS}, {KEY: PLACES}))
        self.assertIn("exactly its committed parts", cloud_machines.assignment_problem({KEY: "spread"}, {KEY: ROWS}, {KEY: {"one": "cloud-01"}}))

    def test_a_cloud_place_builds_without_incremental_files_and_stops_before_building_on_a_small_disk(self):
        need = cloud_machines.BUILD_NEEDS_BYTES
        self.assertEqual(cloud_machines.build_environment("cloud-01"), {"CARGO_INCREMENTAL": "0"})
        for place in ("guest", "single-guest", "one", None):
            self.assertEqual(cloud_machines.build_environment(place), {})
            self.assertIsNone(cloud_machines.disk_problem(place, str(self.root), free=0))
        self.assertIsNone(cloud_machines.disk_problem("cloud-01", str(self.root), free=need))
        line = cloud_machines.disk_problem("cloud-01", str(self.root / "not" / "yet" / "there"), free=need - 1)
        self.assertRegex(line, r"^REFUSED: place cloud-01 has 40\.0 GiB free in ")
        self.assertIn(f" in {os.path.abspath(self.root)}; a place needs 40 GiB for its build, 0.0 GiB are built, so 40.0 GiB must be free. Nothing was built", line)
        self.assertRegex(cloud_machines.disk_problem("cloud-13", str(self.root), free=33 * 1024 ** 3), r" has 33\.0 GiB free ")
        # A repeat comes after the whole build: what the folder holds is not needed again, 5 GiB always are.
        gib = 1024 ** 3
        for free, held, refused in ((34, 13, False), (26, 13, True), (20, 30, False), (5, 60, False), (4.9, 60, True)):
            line = cloud_machines.disk_problem("cloud-06", str(self.root), free=int(free * gib), held=held * gib)
            self.assertEqual(bool(line), refused, (free, held))
        # Without given numbers the folder's own disk and its files are measured, a file with two names once.
        build = self.root / "build"
        (build / "deps").mkdir(parents=True)
        (build / "deps" / "program").write_bytes(b"x" * 300000)
        os.link(build / "deps" / "program", build / "program")
        taken = (build / "program").stat().st_blocks * 512
        self.assertEqual(cloud_machines._held(str(build)), taken)
        self.assertIsNotNone(cloud_machines.disk_problem("cloud-01", str(build), free=need - taken - 1))
        self.assertIsNone(cloud_machines.disk_problem("cloud-01", str(build), free=need - taken))
        real = shutil.disk_usage(self.root).free
        self.assertEqual(cloud_machines.disk_problem("cloud-01", str(build)) is None, real >= need - taken)

    def test_the_runner_gives_each_machine_its_programs_and_parts(self):
        env = {k: v for k, v in os.environ.items() if k != "CONNECT_TEST_RECORDS_SILENCE"}
        run = lambda *more: subprocess.run([sys.executable, str(SCRIPTS / "run-named-evidence.py"), *more], capture_output=True, text=True, env=env)
        first = run("--list", "--place", "cloud-01").stdout
        self.assertEqual(first.count("--test gate6_canonical_runtime "), 1)
        self.assertIn("consultation::groups::replacement::", first)
        self.assertNotIn("--skip", first)
        commands = [line for line in first.splitlines() if "cargo test " in line]
        self.assertTrue(commands and all(line.startswith("CARGO_INCREMENTAL=0 ") for line in commands))
        self.assertNotIn("gate6_canonical_runtime", run("--list", "--place", "guest").stdout)
        self.assertNotIn("CARGO_INCREMENTAL", run("--list", "--place", "guest").stdout)
        self.assertIn("no program is given to place spread", run("--list", "--place", "spread").stderr)
        self.assertIn("one test at a time", run("--list", "--place", "cloud-05", "--threads", "4").stderr)
        self.assertIn("does not name this test", run("--place", "cloud-05", "--out", str(self.root / "x"), "--repeat-timed",
                                                      "connect-server--gate6_canonical_runtime::no::such_test").stderr)


if __name__ == "__main__":
    unittest.main()
