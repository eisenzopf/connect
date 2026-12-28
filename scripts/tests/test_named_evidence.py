"""Synthetic trees and result files. No product test runs."""

import os
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import named_evidence

LONG = "a_person_who_left_is_told_once_and_only_once"
PROGRAM = ("connect-server", "gate9_sample_program")
NAMED = '"--test gate9_sample_program"'
COMMIT, TREE = "1" * 40, "2" * 40


def red(test=LONG, tracked="follow-ups page, phones, line 3"):
    return {PROGRAM + (test,): ("known-red", "why", "owner", tracked, "")}


def ignored(test, log):
    return {PROGRAM + (test,): ("ignored-by-design", "needs a browser", "owner", log, "")}


class NamedEvidence(unittest.TestCase):
    exact = []

    def tree(self, checker, results, inventory=""):
        root = Path(tempfile.mkdtemp())
        crate = root / "crates" / "connect-server"
        (crate / "tests").mkdir(parents=True)
        (crate / "Cargo.toml").write_text('[package]\nname = "connect-server"\n')
        (crate / "tests" / "gate9_sample_program.rs").write_text(f"#[test]\nfn {LONG}() {{}}\n#[test]\nfn other_case() {{}}\n")
        (root / "scripts").mkdir()
        (root / "scripts" / "check-sample.py").write_text(checker)
        (root / "docs" / "evidence" / "gate-6").mkdir(parents=True)
        (root / "docs" / "evidence" / "gate-6" / "inventory.json").write_text(inventory)
        out = root / "results"
        out.mkdir()
        if results is not None:
            (out / "connect-server--gate9_sample_program.tsv").write_text("# connect-server--gate9_sample_program\n" + results)
        return root, named_evidence.read_results([str(out)])

    def judge(self, checker, results, exceptions=None, inventory="", **more):
        root, read = self.tree(checker, results, inventory)
        return named_evidence.judge(str(root), read, exceptions or {}, exact=self.exact, **more)

    def test_a_named_program_whose_tests_all_pass_is_accepted(self):
        lines, failures, programs, tests = self.judge(f'"--test gate9_sample_program {LONG}"', f"{LONG}\tpass\nother_case\tpass\n")
        self.assertEqual(failures, [])
        self.assertEqual((programs, tests), (1, 1))
        self.assertTrue(any(line.startswith("EVIDENCE pass") and LONG in line for line in lines))

    def test_a_named_program_without_a_result_file_fails(self):
        _, failures, _, _ = self.judge(NAMED, None)
        self.assertTrue(failures and failures[0].startswith("PROGRAM MISSING"))

    def test_a_red_test_fails_and_a_fitting_exception_lets_it_past_except_in_the_final_run(self):
        results = f"{LONG}\tfail\nother_case\tpass\n"
        _, failures, _, _ = self.judge(NAMED, results)
        self.assertTrue(any(line.startswith("EVIDENCE RED") for line in failures))
        lines, failures, _, _ = self.judge(NAMED, results, red())
        self.assertEqual(failures, [])
        self.assertTrue(any("excepted as known-red" in line and "tracked at: follow-ups page" in line for line in lines))
        _, failures, _, _ = self.judge(NAMED, results, red(), final=True)
        self.assertEqual(len(failures), 1)
        self.assertIn("never passes the final run", failures[0])

    def test_a_new_red_test_beside_an_excepted_one_still_fails(self):
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tfail\nother_case\tfail\n", red())
        self.assertEqual([line.split("\t")[3] for line in failures], ["other_case"])

    def test_an_ignored_test_fails_and_a_program_of_only_ignored_tests_never_passes(self):
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tignored\nother_case\tpass\n")
        self.assertTrue(any("NOT RUN (ignored)" in line for line in failures))
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tignored\nother_case\tignored\n")
        self.assertTrue(any(line.startswith("PROGRAM NO TEST RAN") for line in failures))

    def test_a_program_of_only_ignored_tests_reads_not_run_and_never_passed(self):
        both = {**ignored(LONG, "logs/a.log"), **ignored("other_case", "logs/b.log")}
        lines, failures, _, _ = self.judge(NAMED, f"{LONG}\tignored\nother_case\tignored\n", both)
        self.assertEqual(failures, [])
        self.assertTrue(any(line.startswith("PROGRAM not run here") for line in lines))
        self.assertFalse(any(line.startswith(("PROGRAM ok", "EVIDENCE pass")) for line in lines))

    def test_the_final_run_wants_the_dedicated_log_to_show_that_test_passing_on_this_commit(self):
        logs = Path(tempfile.mkdtemp())
        head = f"# gate check commit {COMMIT} tree {TREE}\n"
        (logs / "good.log").write_text(head + f"test {LONG} ... ok\ntest result: ok\n")
        (logs / "libtest.log").write_text(head + f"ok {LONG}\n")
        (logs / "no-commit.log").write_text(f"test {LONG} ... ok\n")
        (logs / "other-commit.log").write_text(f"# commit {'3' * 40} tree {TREE}\ntest {LONG} ... ok\n")
        (logs / "other-test.log").write_text(head + f"test {LONG}_too ... ok\ntest other_case ... ok\ntest result: ok\n")
        (logs / "red.log").write_text(head + f"test {LONG} ... ok\ntest {LONG} ... FAILED\n")
        (logs / "ignored.log").write_text(head + f"test {LONG} ... ignored\ntest result: ok\n")
        results = f"{LONG}\tignored\nother_case\tpass\n"

        def final(log):
            return self.judge(NAMED, results, ignored(LONG, log), final=True, log_root=str(logs), commit=COMMIT, tree=TREE)[1]

        self.assertEqual(final("good.log"), [])
        self.assertEqual(final("libtest.log"), [])
        self.assertIn("dedicated log does not exist", final("missing.log")[0])
        self.assertIn("does not name this commit and tree", final("no-commit.log")[0])
        self.assertIn("does not name this commit and tree", final("other-commit.log")[0])
        self.assertIn("own passing line", final("other-test.log")[0])
        self.assertIn("own passing line", final("ignored.log")[0])
        self.assertIn("failing line", final("red.log")[0])
        # Without the commit the check cannot tie the log to anything, so it fails too.
        _, failures, _, _ = self.judge(NAMED, results, ignored(LONG, "good.log"), final=True, log_root=str(logs))
        self.assertEqual(len(failures), 1)

    def test_libtests_own_file_is_read_per_test_and_a_test_it_does_not_hold_is_written_as_failed(self):
        states = named_evidence.read_run_log(
            "failed m::fails\nok m::passes\nignored: needs a browser m::skipped\n"
            'failed: panic did not contain expected string\n      panic message: "b"\n expected substring: "a" m::wrong_message\n')
        self.assertEqual({name: states.get(name) for name in ("m::fails", "m::passes", "m::skipped", "m::wrong_message")},
                         {"m::fails": "fail", "m::passes": "pass", "m::skipped": "ignored", "m::wrong_message": "fail"})
        import importlib.util
        spec = importlib.util.spec_from_file_location("run_named_evidence", SCRIPTS / "run-named-evidence.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        listed = ["m::fails", "m::passes", "m::skipped", "m::never_finished"]
        text = runner.result_file("connect-server", "gate9_sample_program", COMMIT, TREE, listed, states, "cargo test -- x")
        out = Path(tempfile.mkdtemp())
        (out / "connect-server--gate9_sample_program.tsv").write_text(text)
        problems = []
        read = named_evidence.read_results([str(out)], COMMIT, TREE, None, problems)
        self.assertEqual(problems, [])
        self.assertEqual(read[PROGRAM], {"m::fails": "fail", "m::passes": "pass", "m::skipped": "ignored", "m::never_finished": "fail"})

    def test_an_exception_that_no_longer_fits_fails(self):
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tpass\nother_case\tpass\n", red())
        self.assertTrue(any("BUT EXCEPTED AS known-red" in line for line in failures))
        gone = {("connect-server", "gone_program", "some_test"): ("known-red", "why", "owner", "page", "")}
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tpass\nother_case\tpass\n", gone)
        self.assertTrue(any(line.startswith("EXCEPTION UNUSED") for line in failures))

    def test_a_whole_program_can_be_set_aside_only_as_not_evidence_and_shows_who_signed(self):
        whole = {PROGRAM + ("*",): ("not-evidence", "why", "owner", "table line 4", "independent validator; adversarial validator")}
        lines, failures, _, _ = self.judge(NAMED, f"{LONG}\tfail\nother_case\tpass\n", whole, final=True)
        self.assertEqual(failures, [])
        self.assertTrue(any(line.startswith("PROGRAM excepted as not-evidence") and "adversarial validator" in line for line in lines))

    def test_a_file_path_in_an_inventory_is_an_input_and_a_test_name_there_is_a_claim(self):
        path_only = '{"sha256": {"crates/connect-server/tests/gate9_sample_program.rs": "00"}}'
        root, read = self.tree("", None, path_only)
        _, failures, programs, _ = named_evidence.judge(str(root), read, {}, exact=[])
        self.assertEqual((failures, programs), ([], 0))
        report = [line for line in named_evidence.naming_report(str(root), read) if "inventory.json" in line]
        self.assertEqual(len(report), 1)
        self.assertIn("0 programs claimed", report[0])
        self.assertIn("1 programs only as an input path", report[0])
        _, failures, programs, _ = self.judge("", f"{LONG}\tfail\nother_case\tpass\n", inventory=f'{{"tests": ["{LONG}"]}}')
        self.assertEqual(programs, 1)
        self.assertTrue(any(line.startswith("EVIDENCE RED") for line in failures))

    def test_a_named_test_that_no_result_file_lists_fails(self):
        _, failures, _, _ = self.judge(f'"{LONG}"', None)
        self.assertTrue(any(line.startswith("NAME UNRESOLVED") and LONG in line for line in failures))

    def test_a_name_on_a_checkers_exact_list_that_the_binary_does_not_list_fails(self):
        self.exact = [("a checker's list", "gate9_sample_program", "replace_strict::made_up_missing_case"),
                      ("a checker's list", "gate9_sample_program", LONG),
                      ("a checker's list", "program_that_is_gone", "some_case")]
        lines, failures, _, _ = self.judge("", f"{LONG}\tpass\nother_case\tpass\n")
        self.assertEqual(sorted(line.split("\t")[2] for line in failures if line.startswith("NAME MISSING")),
                         ["replace_strict::made_up_missing_case", "some_case"])
        self.assertEqual(len(failures), 2)
        self.assertTrue(any(line.startswith("EVIDENCE pass") and LONG in line for line in lines))
        self.exact = [("a checker's list", "gate9_sample_program", "made_up")]
        _, failures, _, _ = self.judge("", None)
        self.assertTrue(any(line.startswith("PROGRAM MISSING") for line in failures))

    def test_an_exception_needs_every_column_and_the_right_width(self):
        path = Path(tempfile.mkdtemp()) / "exceptions.tsv"
        row = "connect-server\tgate9_sample_program\t{}\t{}\t{}\towner\t{}\t{}\n"
        good = row.format(LONG, "known-red", "why", "follow-ups page, line 3", "")
        signed = row.format("*", "not-evidence", "why", "table line 4", "Independent validator; adversarial validator")
        path.write_text(good + signed)
        self.assertEqual(len(named_evidence.read_exceptions(str(path))), 2)
        for bad in (row.format(LONG, "known-red", "", "page", ""),                      # no reason
                    row.format(LONG, "known-red", "why", "", ""),                       # tracked nowhere
                    row.format("*", "known-red", "why", "page", ""),                    # red for a whole program
                    row.format("*", "ignored-by-design", "why", "a.log", ""),
                    row.format(LONG, "not-evidence", "why", "page", "independent validator; adversarial validator"),
                    row.format("*", "not-evidence", "why", "page", "independent validator"),   # one signature
                    good + good):                                                       # twice
            path.write_text(bad)
            with self.assertRaises(SystemExit):
                named_evidence.read_exceptions(str(path))

    def test_results_must_belong_to_the_commit_and_hold_the_whole_listing(self):
        root = Path(tempfile.mkdtemp())
        head = f"commit {COMMIT} tree {TREE}"
        files = {"connect-server--good": f"{head} listed 2 command cargo test", "connect-server--other_commit": f"commit {'3' * 40} tree {TREE} listed 2 command cargo test",
                 "connect-server--no_commit": "listed 2 command cargo test", "connect-server--short": f"{head} listed 3 command cargo test",
                 "connect-server--no_command": f"{head} listed 2", "no_crate": f"{head} listed 2 command cargo test",
                 "connect-server--old": f"{head} listed 2 command cargo test"}
        for name, first in files.items():
            (root / f"{name}.tsv").write_text(f"# {name} {first}\ncase\tpass\nother\tfail\n")
        os.utime(root / "connect-server--old.tsv", (1000, 1000))
        problems = []
        read = named_evidence.read_results([str(root)], COMMIT, TREE, 2000, problems)
        self.assertEqual(list(read), [("connect-server", "good")])
        self.assertEqual(sorted((line.split("\t")[0], line.split("\t")[2]) for line in problems), [
            ("RESULT DOES NOT HOLD THE BINARY'S WHOLE LISTING", "short"), ("RESULT FROM ANOTHER COMMIT", "no_commit"),
            ("RESULT FROM ANOTHER COMMIT", "other_commit"), ("RESULT OLDER THAN THE COMMIT", "old"),
            ("RESULT WITHOUT A CRATE", "no_crate"), ("RESULT WITHOUT ITS COMMAND", "no_command")])
        _, failures, _, _ = named_evidence.judge(str(self.tree("", None)[0]), read, {}, exact=[], problems=problems)
        self.assertEqual(failures, problems)


if __name__ == "__main__":
    unittest.main()
