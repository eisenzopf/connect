"""One program in named parts, and deletion of a program after its records. Synthetic; no build."""
import contextlib
import hashlib
import importlib.util
import io
import os
from pathlib import Path
import re
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import guest_dedicated, named_evidence, program_files, program_parts, single_guest

spec = importlib.util.spec_from_file_location("runner_parts", SCRIPTS / "run-named-evidence.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
COMMIT, TREE = "1" * 40, "2" * 40
KEY = ("connect-server", "gate9_sample_program")
NAME = "--".join(KEY)
ROWS = [("one", ["a::"]), ("two", ["--skip", "a::"])]
# Stands for cargo and for the program: lists and runs with libtest's own filter rules.
PROGRAM = '''#!%s
import os, sys
TESTS = {"a::first": "ok", "a::second": "ignored", "b::third": "ok", "c::fourth": "ok"}
args, skip, keep, log = sys.argv[1:], [], [], None
while args:
    word = args.pop(0)
    if word == "--skip": skip.append(args.pop(0))
    elif word == "--logfile": log = args.pop(0)
    elif not word.startswith("-"): keep.append(word)
names = [n for n in TESTS if (not keep or any(k in n for k in keep)) and not any(s in n for s in skip)]
if "--list" in sys.argv:
    print("".join(n + ": test\\n" for n in names)); sys.exit()
plan = os.environ.get("PLAN", "")
bad = False
with open(log, "w") as out:
    for n in names:
        if plan == "crash " + n: os._exit(101)
        state = "failed" if plan == "fail " + n else TESTS[n]
        bad |= state == "failed"
        out.write(state + " " + n + "\\n")
if plan == "rebuild" and "b::third" in names:
    with open(sys.argv[0], "a") as own: own.write("# another build\\n")
sys.exit(101 if bad or plan == "dies at the end" else 0)
''' % sys.executable


class Parts(unittest.TestCase):
    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.root = Path(held.name)
        (self.root / "logs").mkdir()
        self.binary = self.root / "program"
        self.binary.write_text(PROGRAM)
        self.binary.chmod(0o755)

    def run_it(self, plan="", rows=ROWS, guest_run=None):
        env = dict(os.environ, PLAN=plan)
        listed = runner.test_names(str(self.binary), [], str(self.root), env)
        command = runner.command(*KEY, 1)
        real = runner.subprocess.Popen
        # The recorded command is cargo's; what starts is the program itself.
        swap = lambda what, **more: real([str(self.binary), *what[what.index("--") + 1:]] if what[0] == "cargo" else what, **more)
        with patch.object(runner.subprocess, "Popen", swap), contextlib.redirect_stdout(io.StringIO()):
            states, record, ran, codes, files = runner.run_parts(
                str(self.root / "logs" / NAME), rows, command, str(self.binary), listed,
                lambda limit, digest, part: f"# {NAME}{part} {digest}\n", {f"{NAME}.{part}": 60 for part, _ in rows}, str(self.root), env)
        text = runner.result_file(*KEY, COMMIT, TREE, listed, states, ran, "", guest_run=guest_run, parts=record)
        self.result = self.root / f"{NAME}.tsv"
        self.result.write_text(text)
        return states, codes, text

    def final(self, rows=ROWS, **more):
        problems = []
        read = named_evidence.read_results([str(self.root)], COMMIT, TREE, None, problems, with_logs=True,
                                           parts={KEY: rows} if rows else {}, **more)
        self.assertEqual(bool(read), not problems)
        return problems[0].split("\t")[0] if problems else read[KEY]

    def test_a_whole_run_in_parts_is_one_accepted_result(self):
        states, codes, text = self.run_it()
        self.assertEqual(states, {"a::first": "pass", "a::second": "ignored", "b::third": "pass", "c::fourth": "pass"})
        self.assertEqual(codes, [0, 0])
        self.assertEqual(self.final(), states)
        # Nothing looser: the form belongs to a divided program only, and a divided program needs it.
        self.assertEqual(self.final(rows=None), "RESULT WITHOUT LIBTEST'S OWN FILE")
        plain = b"ok a::first\n"
        (self.root / "logs" / f"{NAME}.libtest.log").write_bytes(plain)
        self.result.write_text(runner.result_file(*KEY, COMMIT, TREE, ["a::first"], {"a::first": "pass"}, "cargo test",
                                                  hashlib.sha256(plain).hexdigest()))
        self.assertEqual(self.final(rows=None), {"a::first": "pass"})
        self.assertEqual(self.final(), "RESULT WITHOUT THE RECORD OF ITS PARTS")

    def test_a_red_test_is_red_alone_and_an_unfinished_part_is_red_whole(self):
        for plan, red in (("fail b::third", {"b::third"}), ("crash c::fourth", {"b::third", "c::fourth"}),
                          ("dies at the end", {"a::first", "a::second", "b::third", "c::fourth"})):
            states, codes, text = self.run_it(plan)
            self.assertEqual({name for name, state in states.items() if state == "fail"}, red, plan)
            self.assertIn(101, codes)
            self.assertEqual(self.final(), states)
            self.result.write_text(text.replace("b::third\tfail", "b::third\tpass").replace("a::first\tfail", "a::first\tpass"))
            self.assertEqual(self.final(), "RESULT DIFFERS FROM LIBTEST'S OWN FILES")
        self.assertEqual(set(program_parts.states(["x"], {"x": "pass"}, "time-limit").values()), {"fail"})
        self.assertEqual(set(program_parts.states(["x"], {"x": "pass", "y": "pass"}, "0").values()), {"fail"})

    def test_a_division_that_is_not_exactly_the_program_is_red_and_refused(self):
        for rows, wrong in (([("one", ["a::"]), ("two", ["b::"])], "A TEST IN NO PART"),
                            ([("one", ["a::"]), ("two", ["--skip", "a::first"])], "A TEST IN TWO PARTS"),
                            ([("one", ["a::"]), ("two", ["--skip", "a::"]), ("three", ["nothing"])], "AN EMPTY PART")):
            states, _, _ = self.run_it(rows=rows)
            self.assertEqual(set(states.values()), {"fail"})
            self.assertEqual(self.final(rows), wrong)

    def test_another_program_file_between_the_parts_is_red_and_refused(self):
        states, _, _ = self.run_it("rebuild")
        self.assertEqual(set(states.values()), {"fail"})
        self.assertEqual(self.final(), "PARTS OF MORE THAN ONE PROGRAM FILE")

    def test_a_missing_changed_or_older_file_of_a_part_is_refused(self):
        self.run_it("fail b::third")
        logs = self.root / "logs"
        older = (logs / f"{NAME}.two.libtest.log").read_bytes()
        self.run_it()
        for leaf in ("one.libtest.log", "two.libtest.log", "one.list", "two.list", "whole.list"):
            path = logs / f"{NAME}.{leaf}"
            kept = path.read_bytes()
            path.unlink()
            self.assertEqual(self.final(), f"PART WITHOUT ITS FILE ({leaf})")
            path.write_bytes(older if leaf == "two.libtest.log" else kept + b"more\n")
            self.assertEqual(self.final(), f"PART FILE CHANGED OR FROM ANOTHER RUN ({leaf})")
            path.write_bytes(kept)
        self.assertIsInstance(self.final(), dict)

    def test_a_first_line_that_leaves_out_or_renames_a_part_is_refused(self):
        _, _, text = self.run_it()
        one = re.search(r" one=\S+", text)[0]
        for changed, wrong in (
                (text.replace(one, "").replace("parts 2", "parts 1"), "RESULT WITHOUT EXACTLY ITS COMMITTED PARTS"),
                (text.replace(one, one + one), "RESULT WITHOUT EXACTLY ITS COMMITTED PARTS"),
                (text.replace(" one=", " uno="), "RESULT WITHOUT EXACTLY ITS COMMITTED PARTS"),
                (text.replace(" parts 2", " pieces 2"), "RESULT WITHOUT THE RECORD OF ITS PARTS"),
                (text.replace(" parts 2", " results " + "0" * 64 + " parts 2"), "RESULT WITHOUT THE RECORD OF ITS PARTS"),
                (text.replace("--skip a::", "--skip b::"), "PARTS WITHOUT THEIR COMMITTED COMMANDS"),
                (text.replace(" ; cargo test", " ; cargo test --release"), "PARTS WITHOUT THEIR COMMITTED COMMANDS"),
                (text.replace("-- --test-threads=1", "-- --ignored --test-threads=1"), "PARTS WITHOUT THEIR COMMITTED COMMANDS")):
            self.assertNotEqual(changed, text)
            self.result.write_text(changed)
            self.assertEqual(self.final(), wrong)

    def test_the_single_guest_stamp_still_ends_the_first_line(self):
        run = "3" * 32
        _, _, text = self.run_it(guest_run=run)
        prefix = text.partition("\n")[0].partition(" command ")[0]
        self.assertEqual(prefix.count(" place "), 1)
        self.assertTrue(prefix.endswith(" " + single_guest.stamp(run)))
        self.assertIsInstance(self.final(assigned={KEY: single_guest.PLACE}), dict)

    def test_every_run_log_begins_with_the_program_file_and_the_stack_setting(self):
        for env, said in (({}, "not set"), ({"RUST_MIN_STACK": ""}, "not set"), ({"RUST_MIN_STACK": "67108864"}, "67108864")):
            self.assertEqual(runner.log_head("x--y commit c", "a" * 64, 7, env).splitlines(),
                             ["# x--y commit c", f"# program sha256 {'a' * 64} bytes 7", f"# RUST_MIN_STACK {said}"])
        source = (SCRIPTS / "run-named-evidence.py").read_text()
        self.assertEqual(source.count("log_head("), 3)  # its definition, the head of a run's log, and of a repeat's log
        self.assertIn("env = dict(os.environ, **ENVIRONMENT.get((crate, program), {}))", source)

    def test_a_program_that_reaches_its_time_limit_is_ended_with_everything_it_started(self):
        mark = self.root / "still-running"
        script = self.root / "hangs.py"
        late = f"import time; time.sleep(3); open({str(mark)!r}, 'w')"
        script.write_text(f"import subprocess, sys, time\nsubprocess.Popen([sys.executable, '-c', {late!r}])\ntime.sleep(60)\n")
        code, data = runner.run_once([sys.executable, str(script)], str(self.root / "l.log"), str(self.root / "o.log"), "# x\n", 1,
                                     str(self.root), dict(os.environ))
        self.assertEqual((code, data), ("time limit", b""))
        import time
        time.sleep(3.5)
        self.assertFalse(mark.exists())

    def test_the_committed_order_comes_first_and_the_rest_follows_by_name(self):
        repo = str(SCRIPTS.parent)
        first = [line for line in (SCRIPTS.parent / runner.ORDER).read_text().splitlines() if line and not line.startswith("#")]
        known = sorted(named_evidence.places(repo))
        self.assertLessEqual({tuple(name.split("--", 1)) for name in first}, set(known))
        ordered = runner.in_run_order(repo, known)
        self.assertEqual([f"{crate}--{program}" for crate, program in ordered[:len(first)]], first)
        self.assertEqual(ordered[len(first):], sorted(ordered[len(first):]))
        self.assertEqual(sorted(ordered), known)
        self.assertEqual(first[:2], ["connect-server--behaviour_telephone", "connect-server--behaviour_replace_revocation"])
        with tempfile.TemporaryDirectory() as folder:
            self.assertEqual(runner.in_run_order(folder, [("b", "x"), ("a", "y")]), [("a", "y"), ("b", "x")])
            path = Path(folder) / runner.ORDER
            path.parent.mkdir(parents=True)
            path.write_text("# first\nb--x\nc--not-in-this-part\n")
            self.assertEqual(runner.in_run_order(folder, [("a", "y"), ("b", "x")]), [("b", "x"), ("a", "y")])
            path.write_text("b--x\nb--x\n")
            with self.assertRaises(SystemExit):
                runner.in_run_order(folder, [("b", "x")])

    def test_the_committed_division_is_readable_and_has_its_time_limits(self):
        repo = str(SCRIPTS.parent)
        limits, parts = runner.time_limits(repo), program_parts.read(repo)
        self.assertEqual([part for part, _ in parts[("connect-server", "gate6_canonical_runtime")]], ["replacement", "native", "rest"])
        for key, rows in parts.items():
            self.assertIn(key, named_evidence.places(repo))
            self.assertNotIn(key, set(named_evidence.RELEASE_MEASUREMENTS) | {guest_dedicated.AV_PROGRAM})
            self.assertNotIn("--".join(key), limits)
            for part, _ in rows:
                self.assertIn(f"{'--'.join(key)}.{part}", limits)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / program_parts.PARTS
            path.parent.mkdir(parents=True)
            for bad in ("a--b\tone\tx\n", "a--b\tone\tx\na--b\tone\ty\n", "a--b\tone\tx\na--b\ttwo\t--ignored\n",
                        "a--b\tone\tx\na--b\ttwo\t--skip\n", "a--b\tone\tx\na--b\ttwo\t\n", "a--b\tone\tx\na--b\twhole\ty\n",
                        "a--b\tone\tx\na--b\ttwo\t--skip --exact\n"):
                path.write_text(bad)
                with self.assertRaises(SystemExit, msg=bad):
                    program_parts.read(folder)


class Deletion(unittest.TestCase):
    def setUp(self):
        held = tempfile.TemporaryDirectory()
        self.addCleanup(held.cleanup)
        self.target = Path(held.name).resolve() / "target"
        self.deps = self.target / "debug" / "deps"
        self.deps.mkdir(parents=True)
        self.binary = self.deps / "sample-0123456789abcdef"
        self.binary.write_bytes(b"program")
        self.ran = program_files.digest(self.binary)
        self.record = Path(held.name) / "result.tsv"
        self.record.write_text("kept\n")
        self.records = {str(self.record): program_files.digest(self.record)}
        self.said, self.room = [], 10 ** 12
        self.programs = program_files.Programs(str(self.target), self.said.append, lambda: self.room)

    def done(self, binary=None, green=True, records=None, ran=None):
        self.programs.done("x--sample", str(binary or self.binary), "sample", ran or self.ran,
                           self.records if records is None else records, green)
        return self.said[-1]

    def test_only_the_program_that_ran_goes_and_its_neighbours_stay(self):
        others = [self.deps / "sample-0123456789abcdef.d", self.deps / "sample-fedcba9876543210", self.target / "debug" / "connect"]
        for path in others:
            path.write_bytes(b"program")
        self.assertEqual(self.done(), f"PROGRAM DELETED\tx--sample\tsha256 {self.ran} bytes 7")
        self.assertFalse(self.binary.exists())
        self.assertTrue(all(path.exists() for path in others))

    def test_nothing_goes_after_a_red_run_or_without_its_records(self):
        self.assertIn("KEPT", self.done(green=False))
        self.assertIn("records", self.done(records={}))
        self.assertIn("records", self.done(records={**self.records, str(self.record) + ".gone": "0" * 64}))
        self.record.write_text("changed\n")
        self.assertIn("records", self.done())
        self.assertTrue(self.binary.exists())

    def test_every_other_file_is_refused(self):
        outside = self.target.parent / "deps" / self.binary.name
        outside.parent.mkdir()
        outside.write_bytes(b"program")
        product = self.deps / "connect-0123456789abcdef"
        product.write_bytes(b"program")
        link = self.deps / "sample-1111111111111111"
        link.symlink_to(self.binary)
        for path, why in ((outside, "outside"), (self.target / "debug" / "deps" / ".." / "connect", "not a plain file"),
                          (product, "not named"), (link, "not a plain file"), (self.deps, "not a plain file")):
            self.assertIn(why, self.done(binary=path))
        self.assertIn("bytes that ran", self.done(ran="0" * 64))
        os.link(self.binary, self.target / "debug" / "connect-node")
        self.assertIn("second name", self.done())
        self.assertTrue(all(path.exists() for path in (outside, product, self.binary)))

    def test_a_red_program_goes_only_when_the_disk_needs_its_room(self):
        self.done(green=False)
        self.programs.make_room()
        self.assertTrue(self.binary.exists())
        self.room = program_files.ROOM - 1
        self.programs.make_room()
        self.assertFalse(self.binary.exists())
        self.assertTrue(self.said[-1].startswith("PROGRAM DELETED\tx--sample\t") and self.said[-1].endswith(" red, deleted for room"))
        self.assertEqual(self.programs.kept, [])


if __name__ == "__main__":
    unittest.main()
