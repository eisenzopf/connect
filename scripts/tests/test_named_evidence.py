"""Synthetic trees and result files. No product test runs."""

import importlib.util
import os
import re
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import named_evidence, program_parts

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
        (root / "scripts" / "fixtures").mkdir()
        (root / named_evidence.MUST_RUN).write_text("# none in this sample\n")
        (root / named_evidence.REQUIRED_BY_NAME).write_text("# none in this sample\n")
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

    def required(self, results, listed, exceptions=None):
        root, read = self.tree("# names nothing", results)
        (root / named_evidence.REQUIRED_BY_NAME).write_text("# crate, program, test, reason\n" + listed)
        return named_evidence.judge(str(root), read, exceptions or {}, exact=self.exact, final=True)[:2]

    def test_a_test_required_by_name_must_be_there_once_and_pass_and_takes_no_exception(self):
        line = f"connect-server\tgate9_sample_program\t{LONG}\treplaces an older test\n"
        both = f"{LONG}\tpass\nother_case\tpass\n"
        lines, failures = self.required(both, line)
        self.assertEqual(failures, [])
        self.assertTrue(any(l.startswith("REQUIRED TEST") and "\tpass\t" in l for l in lines))
        self.assertTrue(any(l.startswith("EVIDENCE pass") and LONG in l for l in lines))
        for results, word in ((f"{LONG}\tfail\nother_case\tpass\n", "\tred\t"),
                              (f"{LONG}\tignored\nother_case\tpass\n", "ignored, so it did not run"),
                              ("other_case\tpass\n", "not in the binary's listing"),
                              (f"a::{LONG}\tpass\nb::{LONG}\tpass\n", "2 tests match"),
                              (None, "no result file")):
            _, failures = self.required(results, line)
            self.assertTrue(any(l.startswith("REQUIRED TEST") and word in l for l in failures), (word, failures))
        _, failures = self.required(both, "connect-server\tgate9_no_such_program\tsome_test_name\twhy\n")
        self.assertTrue(any("no such program" in l for l in failures))
        # No exception excuses it: neither for the test nor for its whole program.
        _, failures = self.required(f"{LONG}\tfail\nother_case\tpass\n", line, red())
        self.assertTrue(any("takes no exception" in l for l in failures))
        _, failures = self.required(f"{LONG}\tignored\nother_case\tpass\n", line, ignored(LONG, "a.log"))
        self.assertTrue(any("takes no exception" in l for l in failures))
        whole = {PROGRAM + ("*",): ("not-evidence", "why", "owner", "where", "independent validator; adversarial validator")}
        _, failures = self.required(both, line, whole)
        self.assertTrue(any("its program is taken out" in l for l in failures))

    def test_only_the_cells_of_the_required_list_name_a_program_never_its_reason(self):
        root, read = self.tree("# names nothing", f"{LONG}\tpass\nother_case\tpass\n")
        tests = root / "crates" / "connect-server" / "tests"
        (tests / "gate9_other_program.rs").write_text("#[test]\nfn a_case_of_the_other_program_that_nobody_names() {}\n")
        listed = root / named_evidence.REQUIRED_BY_NAME
        other = ("connect-server", "gate9_other_program")
        # A reason that names another program and one of its tests adds nothing.
        listed.write_text(f"connect-server\tgate9_sample_program\t{LONG}\treplaces --test gate9_other_program "
                          "a_case_of_the_other_program_that_nobody_names in crates/connect-server/tests/gate9_other_program.rs\n")
        self.assertEqual(named_evidence.required_programs(str(root)), {PROGRAM})
        programs, tests_named, _ = named_evidence.named(str(root), read)
        self.assertNotIn(other, programs)
        self.assertFalse(any(key == other for key, _ in tests_named))
        lines, failures, count, _ = named_evidence.judge(str(root), read, {}, exact=self.exact, final=True)
        self.assertEqual((failures, count), ([], 1))
        self.assertFalse(any("gate9_other_program" in line for line in lines))
        # A reason that says nothing of the program hides nothing: the cells alone demand it.
        listed.write_text(f"connect-server\tgate9_sample_program\t{LONG}\tno name in this sentence\n")
        self.assertEqual(named_evidence.required_programs(str(root)), {PROGRAM})
        (root / "results" / "connect-server--gate9_sample_program.tsv").unlink()
        failures = named_evidence.judge(str(root), named_evidence.read_results([str(root / "results")]), {},
                                        exact=self.exact, final=True)[1]
        self.assertTrue(any(line.startswith("REQUIRED TEST") and "no result file" in line for line in failures))
        self.assertTrue(any(line.startswith("PROGRAM MISSING") for line in failures))

    def test_a_missing_required_list_fails_the_check(self):
        root, read = self.tree(NAMED, f"{LONG}\tpass\nother_case\tpass\n")
        self.assertEqual(named_evidence.judge(str(root), read, {}, exact=self.exact, final=True)[1], [])
        (root / named_evidence.REQUIRED_BY_NAME).unlink()
        for final in (False, True):
            failures = named_evidence.judge(str(root), read, {}, exact=self.exact, final=final)[1]
            self.assertTrue(any(line.startswith("REQUIRED LIST MISSING") for line in failures))

    def test_a_malformed_or_repeated_line_of_the_required_list_stops_the_check(self):
        for listed in ("connect-server\tgate9_sample_program\tname_only\n",
                       f"connect-server\tgate9_sample_program\t{LONG}\twhy\nconnect-server\tgate9_sample_program\t{LONG}\twhy\n"):
            with self.assertRaises(SystemExit):
                self.required(f"{LONG}\tpass\n", listed)

    def taken_out(self, results, exceptions, page, final=True):
        root, read = self.tree(NAMED, results)
        if page is not None:
            (root / "docs" / "engineering").mkdir(parents=True)
            (root / named_evidence.NOT_RUN_PAGE).write_text(page)
        return named_evidence.judge(str(root), read, exceptions, exact=self.exact, final=final)[:2]

    def test_what_the_owner_took_out_reads_not_run_and_never_passed(self):
        signed = "owner 2026-12-29 project chat 00:23 UTC; independent validator; adversarial validator"
        page = named_evidence.NOT_RUN_PAGE
        words = named_evidence.NOT_RUN_WORDS
        whole = {PROGRAM + ("*",): ("not-run-since-migration", "old proof", "nobody", page, signed)}
        text = f"Each entry: {words}.\n- `gate9_sample_program`\n"
        # A whole program: no result file is needed, the line says NOT RUN, also in the final run.
        lines, failures = self.taken_out(None, whole, text)
        self.assertEqual(failures, [])
        self.assertEqual([line.split("\t")[0] for line in lines], ["PROGRAM NOT RUN since the migration", "CHECKER NOT EVIDENCE"])
        self.assertEqual(lines[1].split("\t")[1:4], ["scripts/check-sample.py", "connect-server", "gate9_sample_program"])
        self.assertFalse(any("pass" in line.split("\t")[0].lower() for line in lines))
        # The page must name it and must hold the sentence.
        for bad in (None, f"{words}\n- `another_program`\n", "- `gate9_sample_program`\n"):
            _, failures = self.taken_out(None, whole, bad)
            self.assertEqual([line.split("\t")[0] for line in failures], ["EXCEPTION NOT ON THE PAGE"])
        # One test: red or ignored it reads NOT RUN; when it passes the line must go.
        one = {PROGRAM + (LONG,): ("not-run-since-migration", "old proof", "nobody", page, signed)}
        text = f"{words}\n- `gate9_sample_program` `{LONG}`\n"
        lines, failures = self.taken_out(f"{LONG}\tfail\nother_case\tpass\n", one, text)
        self.assertEqual(failures, [])
        self.assertTrue(any(line.startswith("EVIDENCE NOT RUN since the migration") and "red here" in line for line in lines))
        _, failures = self.taken_out(f"{LONG}\tpass\nother_case\tpass\n", one, text)
        self.assertTrue(any("BUT EXCEPTED AS not-run-since-migration" in line for line in failures))
        # Another red test of the same program still fails.
        _, failures = self.taken_out(f"{LONG}\tfail\nother_case\tfail\n", one, text)
        self.assertEqual([line.split("\t")[3] for line in failures], ["other_case"])

    def test_the_runner_neither_builds_nor_runs_a_program_the_owner_took_out(self):
        import subprocess
        runner = str(SCRIPTS / "run-named-evidence.py")
        env = {k: v for k, v in os.environ.items() if k != "CONNECT_TEST_RECORDS_SILENCE"}
        before = subprocess.run([sys.executable, runner, "--list"], capture_output=True, text=True, env=env).stdout
        self.assertIn("-p connect-client --features test-support --test sdk_contract ", before)
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "exceptions.tsv")
            with open(path, "w") as handle:
                handle.write("connect-client\tsdk_contract\t*\tnot-run-since-migration\told proof\tnobody\t"
                             + named_evidence.NOT_RUN_PAGE + "\towner 2026-12-29 project chat 00:23 UTC; independent validator; adversarial validator\n")
            after = subprocess.run([sys.executable, runner, "--list", "--exceptions", path], capture_output=True, text=True, env=env).stdout
        self.assertNotIn("--test sdk_contract ", after)
        self.assertIn("NOT RUN since the migration\tconnect-client--sdk_contract", after)
        self.assertEqual(len(after.splitlines()), len(before.splitlines()))  # one command less, one line that says so

    def test_a_program_the_confirming_run_must_run_cannot_be_taken_out_or_be_missing(self):
        signed = "owner 2026-12-29 project chat 00:23 UTC; independent validator; adversarial validator"
        page = named_evidence.NOT_RUN_PAGE
        text = f"{named_evidence.NOT_RUN_WORDS}\n- `gate9_sample_program`\n"

        def judged(results, exceptions, must="connect-server--gate9_sample_program\n"):
            root, read = self.tree(NAMED, results)
            (root / "docs" / "engineering").mkdir(parents=True)
            (root / page).write_text(text)
            (root / "scripts" / "fixtures").mkdir(parents=True, exist_ok=True)
            (root / named_evidence.MUST_RUN).write_text("# comment\n" + must)
            return named_evidence.judge(str(root), read, exceptions, exact=self.exact, final=True)[1]

        whole = {PROGRAM + ("*",): ("not-run-since-migration", "old proof", "nobody", page, signed)}
        self.assertTrue(any(line.startswith("MUST RUN\t") and "may not take it out" in line for line in judged(None, whole)))
        self.assertEqual(judged(None, whole, must=""), [])  # the same line is accepted for a program the list does not name
        self.assertTrue(any(line.startswith("MUST RUN\t") and "no result file" in line for line in judged(None, {})))
        self.assertEqual(judged(f"{LONG}\tpass\nother_case\tpass\n", {}), [])
        # Before, these programs ran under plain cargo: no line may excuse one of their tests.
        for kind, state in (("known-red", "fail"), ("not-run-since-migration", "fail"), ("no-fault-fails-it", "pass")):
            one = {PROGRAM + (LONG,): (kind, "why", "nobody", page, signed)}
            failures = judged(f"{LONG}\t{state}\nother_case\tpass\n", one)
            self.assertTrue(any(line.startswith("MUST RUN\t") and "may not excuse a test" in line for line in failures), kind)
        # Without the list nothing is guarded: that fails.
        root, read = self.tree(NAMED, f"{LONG}\tpass\nother_case\tpass\n")
        (root / named_evidence.MUST_RUN).unlink()
        failures = named_evidence.judge(str(root), read, {}, exact=self.exact, final=True)[1]
        self.assertEqual([line.split("\t")[0] for line in failures], ["MUST RUN LIST MISSING"])

    def test_a_retired_test_of_a_must_run_program_counts_only_while_its_required_cover_passes(self):
        signed = "owner 2027-01-02 project chat 00:23 UTC; independent validator; adversarial validator"
        page, cover = named_evidence.NOT_RUN_PAGE, "today::the_same_sentence_on_the_path_of_today"
        named_cover = f"covered by connect-server--gate9_cover::{cover}"
        reason = named_cover + "; the old path has no caller"

        def judged(reason=reason, listed=(cover,), covering=f"{cover}\tpass\n", retired="fail", kind="not-run-since-migration",
                   test=LONG, extra=None):
            root, _ = self.tree(NAMED, f"{LONG}\t{retired}\nother_case\tpass\n")
            (root / "crates" / "connect-server" / "tests" / "gate9_cover.rs").write_text("")
            (root / "docs" / "engineering").mkdir(parents=True)
            (root / page).write_text(f"{named_evidence.NOT_RUN_WORDS}\n- `gate9_sample_program` `{LONG}`\n")
            (root / named_evidence.MUST_RUN).write_text("connect-server--gate9_sample_program\n")
            (root / named_evidence.REQUIRED_BY_NAME).write_text(
                "".join(f"connect-server\tgate9_cover\t{name}\tstands for an older test\n" for name in listed))
            if covering is not None:
                (root / "results" / "connect-server--gate9_cover.tsv").write_text("# connect-server--gate9_cover\n" + covering)
            lines = {PROGRAM + (test,): (kind, reason, "nobody", page, signed), **(extra or {})}
            read = named_evidence.read_results([str(root / "results")])
            return named_evidence.judge(str(root), read, lines, exact=self.exact, final=True)[:2]

        lines, failures = judged()
        self.assertEqual(failures, [])
        self.assertEqual([line for line in lines if line.startswith("RETIRED TEST")],
                         [f"RETIRED TEST\tconnect-server\tgate9_sample_program\t{LONG}\t{reason}"])
        self.assertTrue(any(line.startswith("EVIDENCE NOT RUN since the migration") and LONG in line for line in lines))
        self.assertFalse(any(line.startswith("EVIDENCE pass") and LONG in line for line in lines))

        second = "today::the_second_sentence"
        both = named_cover + "; covered by connect-server--gate9_cover::" + second + "; why"
        self.assertEqual(judged(both, (cover, second), f"{cover}\tpass\n{second}\tpass\n")[1], [])
        tail = cover.split("::")[1]
        excused = {("connect-server", "gate9_cover", cover): ("ignored-by-design", "why", "nobody", "a.log", "")}
        for word, case in (
                ("names no covering test", dict(reason="red since the migration")),
                ("names no covering test", dict(reason="the old path has no caller; " + named_cover)),
                ("in a form or a place", dict(reason=reason + " and covered by another one")),
                ("is not in scripts/fixtures/required-tests-by-name.tsv", dict(listed=())),
                ("is not in scripts/fixtures/required-tests-by-name.tsv", dict(listed=(tail,))),
                ("has no result file", dict(covering=None)),
                ("under that exact name", dict(covering=f"elsewhere::{cover}\tpass\n")),
                ("is red", dict(covering=f"{cover}\tfail\n")),
                ("is ignored", dict(covering=f"{cover}\tignored\n")),
                ("is red", dict(reason=both, listed=(cover, second), covering=f"{cover}\tpass\n{second}\tfail\n")),
                ("excused by an exception line", dict(covering=f"{cover}\tignored\n", extra=excused))):
            failures = judged(**case)[1]
            self.assertTrue(any(line.startswith("MUST RUN\t") and "may not excuse a test" in line and word in line
                                for line in failures), (word, failures))
        # The retired test passes again: its line must go.
        self.assertTrue(any("BUT EXCEPTED AS not-run-since-migration" in line for line in judged(retired="pass")[1]))
        # A cover helps no other kind, and never a whole program.
        self.assertTrue(any("a known-red line may not excuse" in line for line in judged(kind="known-red")[1]))
        self.assertTrue(any("may not take it out" in line for line in judged(test="*")[1]))

    def test_a_red_test_of_a_must_run_program_may_stand_for_a_limit_only_when_it_is_published_and_the_owner_signed(self):
        page, release = named_evidence.NOT_RUN_PAGE, "docs/releases/v9.md"
        sentence = "A task's recall does not list calls."
        good = f'accepted limit in {release}: "{sentence}"; the old test fails in its fixture'
        owner = "adversarial validator; independent validator; owner 2027-01-02 project chat 01:59 UTC: decide for me"

        def judged(reason=good, signed=owner, published=f"- {sentence}\n", release_page=True):
            root, _ = self.tree(NAMED, f"{LONG}\tfail\nother_case\tpass\n")
            (root / "docs" / "engineering").mkdir(parents=True)
            (root / page).write_text(f"{named_evidence.NOT_RUN_WORDS}\n- `gate9_sample_program` `{LONG}`\n")
            if release_page:
                (root / "docs" / "releases").mkdir(parents=True)
                (root / release).write_text("# Notes\n" + published)
            (root / named_evidence.MUST_RUN).write_text("connect-server--gate9_sample_program\n")
            (root / named_evidence.REQUIRED_BY_NAME).write_text("")
            lines = {PROGRAM + (LONG,): ("not-run-since-migration", reason, "nobody", page, signed)}
            read = named_evidence.read_results([str(root / "results")])
            return named_evidence.judge(str(root), read, lines, exact=self.exact, final=True)[:2]

        lines, failures = judged()
        self.assertEqual(failures, [])
        self.assertEqual([line for line in lines if line.startswith("ACCEPTED LIMIT")],
                         [f"ACCEPTED LIMIT\tconnect-server\tgate9_sample_program\t{LONG}\t{good}"])
        self.assertFalse(any(line.startswith("EVIDENCE pass") and LONG in line for line in lines))
        for word, case in (
                ("does not hold the sentence", dict(published="- A task's recall lists calls.\n")),
                ("does not exist", dict(release_page=False)),
                ("names no accepted limit", dict(reason="accepted limit in docs/releases/v9.md: no quotes")),
                ("names no accepted limit", dict(reason=f'accepted limit in ../v9.md: "{sentence}"')),
                ("the owner did not sign", dict(signed="adversarial validator; independent validator; owner")),
        ):
            failed = judged(**case)[1]
            self.assertTrue(any("MUST RUN" in line and word in line for line in failed), (word, failed))

    def test_the_committed_exceptions_hold_exactly_one_accepted_limit(self):
        # A further one is a limit of the product that the owner accepted: the reviewer reads it and changes this list.
        lines = named_evidence.read_exceptions(str(SCRIPTS / "fixtures" / "named-evidence-exceptions.tsv"))
        limits = sorted(key for key, line in lines.items() if line[1].startswith("accepted limit in "))
        self.assertEqual(limits, [
            ("connect-store", "lib", "connection_control::tests::native_stream_authority::dtmf_gateways::"
             "native_gateway_dtmf_reservation_storage_failure_retries_metadata_without_another_attempt"),
            ("connect-store", "lib", "tasks::tests::recall_sources::"
             "session_recall_has_recorded_timestamp_and_current_ended_leg_metadata")])
        self.assertEqual([lines[key][0] for key in limits], ["accepted-red-at", "not-run-since-migration"])
        words, file, place = named_evidence.red_at(lines[limits[0]][1])
        self.assertEqual((words, place), ('Error { code: "forbidden"', 400))
        # The accepted place is the line of the unwrap of the write after the trigger was dropped.
        source = (SCRIPTS.parent / file).read_text().splitlines()
        self.assertEqual([line.strip() for line in source[place - 3:place]],
                         ["s.f.store", '.try_start_native_dtmf_gateway_write(&read, "original-sip-schedule")', ".unwrap();"])
        self.assertIn('.execute_batch("DROP TRIGGER fail_gateway_attempt")', source[place - 5])

    def test_an_accepted_red_at_test_is_green_when_green_and_red_only_at_its_place_with_its_words(self):
        page, release = "docs/engineering/gate-6-follow-ups.md", "docs/releases/v9.md"
        sentence = "Under load a key tone may be refused instead of retried."
        place = "crates/x/src/tests/keys.rs"
        good = f"accepted limit in {release}: \"{sentence}\"; red only with 'code: \"forbidden\"' at {place}:400; seen under load"
        owner = "adversarial validator; independent validator; owner 2027-01-02 project chat 01:59 UTC: decide for me"
        report = (f"---- {LONG} stdout ----\n\nthread '{LONG}' (7) panicked at {place}:400:10:\n"
                  "called `Result::unwrap()` on an `Err` value: Error { code: \"forbidden\", message: \"no\" }\n\n"
                  "---- other_case stdout ----\nthread 'other_case' panicked at crates/y.rs:1:1:\nforbidden\n\nfailures:\n")

        def judged(state="fail", reason=good, signed=owner, output=report, published=f"- {sentence}\n"):
            root, _ = self.tree(NAMED, f"{LONG}\t{state}\nother_case\tpass\n")
            (root / "docs" / "releases").mkdir(parents=True)
            (root / release).write_text("# Notes\n" + published)
            (root / named_evidence.MUST_RUN).write_text("connect-server--gate9_sample_program\n")
            (root / named_evidence.REQUIRED_BY_NAME).write_text("")
            lines = {PROGRAM + (LONG,): ("accepted-red-at", reason, "nobody", page, signed)}
            read = named_evidence.read_results([str(root / "results")])
            asked = []
            result = named_evidence.judge(str(root), read, lines, exact=self.exact, final=True,
                                          run_output=lambda crate, program: asked.append((crate, program)) or output)[:2]
            return result + (asked,)

        lines, failures, asked = judged()
        self.assertEqual(failures, [])
        self.assertEqual(asked, [PROGRAM])
        self.assertEqual([line.split("\t")[0] for line in lines if LONG in line and line.startswith("EVIDENCE")],
                         ["EVIDENCE RED AS THE ACCEPTED LIMIT"])
        lines, failures, asked = judged(state="pass")  # a green stays a green, and the record says so
        self.assertEqual(failures, [])
        self.assertEqual(asked, [])
        self.assertTrue(any(line.startswith("EVIDENCE pass") and "was not needed" in line for line in lines))
        for word, case in (
                ("red at another place: crates/x/src/tests/keys.rs:401", dict(output=report.replace(":400:10", ":401:10"))),
                ("red at another place: crates/z.rs:400", dict(output=report.replace(f"{place}:400:10", "crates/z.rs:400:10"))),
                ("with other words", dict(output=report.replace('code: \"forbidden\"', 'code: \"conflict\"'))),
                ("holds 0 failure reports", dict(output="")),
                ("holds 0 failure reports", dict(output=None)),
                ("holds 2 failure reports", dict(output=report + report)),
                ("red at another place", dict(output=report.replace(f"panicked at {place}:400:10:", f"panicked at {place}:400:10:\nthen panicked at crates/q.rs:9:9:"))),
                ("ignored, so it did not run", dict(state="ignored")),
                ("does not hold the sentence", dict(published="- Another sentence.\n")),
                ("does not hold the sentence", dict(state="pass", published="- Another sentence.\n")),
                ("the owner did not sign", dict(signed="adversarial validator; independent validator; owner")),
        ):
            failed = judged(**case)[1]
            self.assertTrue(any(LONG in line and word in line for line in failed), (word, failed))
        # Only this test's own report counts: the other test's "forbidden" at another place does not help or harm.
        only_other = report.split("---- other_case")[0].replace(f"---- {LONG} stdout ----", "---- elsewhere stdout ----")
        self.assertTrue(judged(output=only_other)[1])

    def test_an_accepted_red_at_line_is_read_only_in_its_form_and_with_the_owner(self):
        head = "connect-store\tlib\t{test}\taccepted-red-at\t{reason}\tcoordinator\tdocs/engineering/gate-6-follow-ups.md\t{signed}\n"
        reason = "accepted limit in docs/releases/v9.md: \"A sentence.\"; red only with 'forbidden' at crates/x/src/t.rs:4; why"
        signed = "adversarial validator 2027-01-02: read; independent validator: the same; owner 2027-01-02 project chat 01:59 UTC: go"
        path = Path(tempfile.mkdtemp()) / "exceptions.tsv"
        path.write_text(head.format(test="m::t", reason=reason, signed=signed))
        self.assertEqual(named_evidence.read_exceptions(str(path))[("connect-store", "lib", "m::t")][0], "accepted-red-at")
        self.assertEqual(named_evidence.red_at(reason), ("forbidden", "crates/x/src/t.rs", 4))
        for case in (dict(test="*"), dict(reason="accepted limit in docs/releases/v9.md: \"A sentence.\"; why"),
                     dict(reason="red only with 'forbidden' at crates/x/src/t.rs:4"),
                     dict(reason=reason.replace("t.rs:4", "t.rs")), dict(signed="adversarial validator; independent validator"),
                     dict(signed="independent validator; owner 2027-01-02 project chat"),
                     dict(signed="adversarial validator; independent validator; owner")):
            path.write_text(head.format(**(dict(test="m::t", reason=reason, signed=signed) | case)))
            with self.assertRaises(SystemExit, msg=case):
                named_evidence.read_exceptions(str(path))

    def test_the_runner_lets_an_accepted_red_at_test_be_red_and_leaves_the_place_to_the_final_check(self):
        listed, states = ["a", "b"], {"a": "fail", "b": "pass"}
        line = {("c", "p", "a"): ("accepted-red-at", "r", "o", "t", "s")}
        self.assertEqual(named_evidence.only_retired_failed("c", "p", listed, states, 101, line), ["a"])
        self.assertEqual(named_evidence.only_retired_failed("c", "p", listed, states, 101, {}), [])
        self.assertEqual(named_evidence.only_retired_failed("c", "p", listed, {"a": "pass", "b": "pass"}, 0, line), [])
        self.assertEqual(named_evidence.only_retired_failed("c", "p", listed, {"a": "fail", "b": "fail"}, 101, line), [])

    def test_the_runner_takes_red_tests_only_when_every_one_is_retired_and_only_the_final_check_passes_them(self):
        import contextlib
        import io
        import json
        from unittest.mock import patch
        spec = importlib.util.spec_from_file_location("runner_retired", SCRIPTS / "run-named-evidence.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        signed = "owner 2027-01-02 project chat 00:23 UTC; independent validator; adversarial validator"
        page, name, cover = named_evidence.NOT_RUN_PAGE, "connect-server--gate9_sample_program", "the_same_sentence_of_today"
        tests = (LONG, "other_case", cover)
        reason = f"covered by {name}::{cover}; the old path has no caller"

        def ran(red=(LONG,), code=101, kind="not-run-since-migration", final=True, lost=(), guest=False, reason=reason, limit=60):
            """main() on a small committed tree, with a cargo that answers what the case says."""
            root, _ = self.tree(NAMED, None)
            tools = Path(tempfile.mkdtemp())
            (root / "docs" / "engineering").mkdir(parents=True)
            (root / page).write_text(f"{named_evidence.NOT_RUN_WORDS}\n- `gate9_sample_program` `{LONG}`\n")
            (root / named_evidence.MUST_RUN).write_text(name + "\n")
            (root / named_evidence.PLACES).write_text(name + "\tone\n")
            (root / named_evidence.REQUIRED_BY_NAME).write_text(f"connect-server\tgate9_sample_program\t{cover}\tof today\n")
            exceptions = root / "scripts" / "fixtures" / "named-evidence-exceptions.tsv"
            tracked = page if kind != "known-red" else "follow-ups"
            exceptions.write_text("\t".join(("connect-server", "gate9_sample_program", LONG, kind, reason, "nobody", tracked, signed)) + "\n")
            (root / ".gitignore").write_text("out/\n")
            git = ["git", "-C", str(root), "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"]
            for what in (["init", "-q"], ["add", "-A"], ["commit", "-qm", "sample"]):
                subprocess.run(git + what, check=True)
            binary = tools / "binary"
            binary.write_text("#!/bin/sh\n" + "".join(f"echo '{test}: test'\n" for test in tests))
            artifact = json.dumps({"reason": "compiler-artifact", "executable": str(binary), "profile": {"test": True},
                                   "target": {"kind": ["test"], "name": "gate9_sample_program"}})
            log = "".join(f"{'failed' if test in red else 'ok'} {test}\n" for test in tests if test not in lost)
            cargo = tools / "cargo"
            cargo.write_text(f"#!{sys.executable}\nimport os, sys, time\n"
                             f"if '--no-run' in sys.argv:\n    print({artifact!r}); sys.exit(0)\n"
                             f"open(sys.argv[-1], 'w').write({log!r})\n"
                             + ("time.sleep(30)\n" if code == "time limit" else
                                f"os.kill(os.getpid(), {-code})\n" if code < 0 else f"sys.exit({code})\n"))
            for tool in (binary, cargo):
                tool.chmod(0o755)
            argv = ["runner", "--repo", str(root), "--out", str(root / "out"), "--exceptions", str(exceptions)]
            argv += ["--time-limit", str(limit)] if not guest else ["--single-guest", "--before-final", runner.guest_dedicated.HOOK]
            env = {key: value for key, value in os.environ.items() if key != "CONNECT_TEST_RECORDS_SILENCE"}
            env["PATH"] = f"{tools}:{env['PATH']}"
            recorded = []
            with contextlib.ExitStack() as patches, contextlib.redirect_stdout(io.StringIO()) as said:
                patches.enter_context(patch.dict(os.environ, env, clear=True))
                patches.enter_context(patch.object(sys, "argv", argv + (["--final"] if final else [])))
                if guest:
                    patches.enter_context(patch.object(runner, "ROOT", str(root)))
                    patches.enter_context(patch.object(runner.single_guest, "start", return_value="a" * 32))
                    patches.enter_context(patch.object(runner.single_guest, "finish", side_effect=lambda *what: recorded.append(what[3])))
                    patches.enter_context(patch.object(runner.guest_dedicated, "prepare"))
                    patches.enter_context(patch.object(runner.guest_dedicated, "refusal", return_value=0))
                result = runner.main()
            return (result, recorded, said.getvalue()) if guest else (result, said.getvalue())

        result, said = ran()
        self.assertEqual(result, 0, said)
        self.assertIn(f"RETIRED, RED\t{name}\t1 tests", said)
        result, said = ran(final=False)
        self.assertEqual(result, 1)
        self.assertIn("NOT JUDGED", said)
        self.assertEqual(ran(red=(), code=0, kind="ignored-by-design", final=False)[0], 0)  # nothing red: as before
        self.assertEqual(ran(reason="red since the migration")[0], 1)  # the line is not valid: the final check says so
        refused = (dict(red=(LONG, "other_case")), dict(code=1), dict(code=0), dict(code=-9), dict(code="time limit", limit=2),
                   dict(lost=("other_case",)), dict(lost=(LONG,)), dict(red=(), code=101), dict(kind="known-red"))
        for case in refused:
            result, said = ran(**case)
            self.assertEqual(result, 1, case)
            self.assertNotIn("RETIRED, RED", said, case)
        # The guest run's own record follows the same rule, and the run alone is no success.
        result, recorded, _ = ran(guest=True, final=False)
        self.assertEqual((result, recorded), (1, [True]))
        for case in refused:
            if case.get("code") != "time limit":  # a guest run takes only the committed limits
                self.assertEqual(ran(guest=True, final=False, **case)[:2], (1, [False]), case)

    def test_the_owners_signature_says_when_and_where(self):
        row = "connect-server\tgate9_sample_program\t*\tnot-run-since-migration\told proof\tnobody\t" + named_evidence.NOT_RUN_PAGE + "\t{}\n"
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "exceptions.tsv")
            for bad in ("owner; independent validator; adversarial validator",
                        "route owner 2026-12-29 chat; independent validator; adversarial validator",
                        "owner 2026-12-29; independent validator; adversarial validator"):
                Path(path).write_text(row.format(bad))
                with self.assertRaises(SystemExit, msg=bad):
                    named_evidence.read_exceptions(path)
            Path(path).write_text(row.format("independent validator; adversarial validator; owner 2026-12-29 project chat 00:23 UTC"))
            self.assertEqual(len(named_evidence.read_exceptions(path)), 1)

    def test_the_runs_record_carries_the_notes_and_a_note_that_points_at_nothing_fails(self):
        lines, failures = named_evidence.run_notes(str(SCRIPTS.parent))
        self.assertEqual(failures, [])
        self.assertTrue(any(line.startswith("RUN NOTE\tcrates/connect-server/tests/behaviour_assistant_written_text.rs\t") for line in lines))
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "scripts" / "fixtures").mkdir(parents=True)
            (root / "docs" / "engineering").mkdir(parents=True)
            (root / "crates").mkdir()
            (root / "crates" / "kept.rs").write_text("")
            (root / named_evidence.FOLLOW_UPS).write_text("- Hosted assistant: one thing\n")
            note = root / named_evidence.RUN_NOTES
            note.write_text("crates/kept.rs\twhy\tHosted assistant: one thing\n")
            self.assertEqual(named_evidence.run_notes(folder)[1], [])
            note.write_text("crates/gone.rs\twhy\tHosted assistant: one thing\n")
            self.assertEqual(named_evidence.run_notes(folder)[1][0].split("\t")[0], "RUN NOTE WITHOUT ITS FILE")
            note.write_text("crates/kept.rs\twhy\tAnother entry\n")
            self.assertEqual(named_evidence.run_notes(folder)[1][0].split("\t")[0], "RUN NOTE WITHOUT ITS ENTRY")
            note.write_text("crates/kept.rs\twhy\n")
            with self.assertRaises(SystemExit):
                named_evidence.run_notes(folder)

    def test_a_longer_time_limit_is_a_committed_line_for_a_program_the_runner_runs(self):
        spec = importlib.util.spec_from_file_location("runner_limits", SCRIPTS / "run-named-evidence.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        limits = runner.time_limits(str(SCRIPTS.parent))
        self.assertGreater(limits["connect-server--gate6_canonical_runtime.replacement"], 3600)
        known = set(Path(SCRIPTS / "fixtures" / "confirming-run-places.tsv").read_text().replace("\t", "\n").split("\n"))
        known |= {f"{'--'.join(key)}.{part}" for key, rows in program_parts.read(str(SCRIPTS.parent)).items() for part, _ in rows}
        self.assertEqual(set(limits) - known, set())
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder) / "scripts" / "fixtures").mkdir(parents=True)
            line = Path(folder) / runner.TIME_LIMITS
            for bad in ("a--b\tsoon\twhy\n", "a--b\t9\n", "a--b\t9\twhy\na--b\t8\twhy\n"):
                line.write_text(bad)
                with self.assertRaises(SystemExit):
                    runner.time_limits(folder)

    def test_a_test_no_fault_can_fail_is_printed_as_not_evidence(self):
        signed = "owner 2026-12-29 project chat 00:23 UTC; independent validator; adversarial validator"
        page = named_evidence.NOT_RUN_PAGE
        one = {PROGRAM + (LONG,): ("no-fault-fails-it", "four plants, none red", "nobody", page, signed)}
        text = f"{named_evidence.NOT_RUN_WORDS}\n- `gate9_sample_program` `{LONG}`\n"
        lines, failures = self.taken_out(f"{LONG}\tpass\nother_case\tpass\n", one, text)
        self.assertEqual(failures, [])
        self.assertTrue(any(line.startswith("PASS, NOT EVIDENCE") for line in lines))
        self.assertFalse(any(line.startswith("EVIDENCE pass") and LONG in line for line in lines))
        _, failures = self.taken_out(f"{LONG}\tfail\nother_case\tpass\n", one, text)
        self.assertEqual(len(failures), 1)

    def test_the_two_owner_kinds_need_the_page_and_three_signatures(self):
        path = Path(tempfile.mkdtemp()) / "exceptions.tsv"
        row = "connect-server\tgate9_sample_program\t{}\t{}\twhy\towner\t{}\t{}\n"
        page, signed = named_evidence.NOT_RUN_PAGE, "owner 2026-12-29 project chat 00:23 UTC; independent validator; adversarial validator"
        path.write_text(row.format("*", "not-run-since-migration", page, signed)
                        + row.format(LONG, "no-fault-fails-it", page, signed))
        self.assertEqual(len(named_evidence.read_exceptions(str(path))), 2)
        for bad in (row.format("*", "not-run-since-migration", "another page", signed),
                    row.format("*", "not-run-since-migration", page, "independent validator; adversarial validator"),
                    row.format(LONG, "not-run-since-migration", page, "owner; adversarial validator"),
                    row.format("*", "no-fault-fails-it", page, signed)):
            path.write_text(bad)
            with self.assertRaises(SystemExit):
                named_evidence.read_exceptions(str(path))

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
        import hashlib
        libtest = "failed m::fails\nok m::passes\nignored: needs a browser m::skipped\n"
        digest = hashlib.sha256(libtest.encode()).hexdigest()
        text = runner.result_file("connect-server", "gate9_sample_program", COMMIT, TREE, listed, states, "cargo test -- x", digest)
        out = Path(tempfile.mkdtemp())
        (out / "connect-server--gate9_sample_program.tsv").write_text(text)
        problems = []
        read = named_evidence.read_results([str(out)], COMMIT, TREE, None, problems)
        self.assertEqual(problems, [])
        self.assertEqual(read[PROGRAM], {"m::fails": "fail", "m::passes": "pass", "m::skipped": "ignored", "m::never_finished": "fail"})

        # The final run reads libtest's own file beside the result file.
        def final():
            problems = []
            named_evidence.read_results([str(out)], COMMIT, TREE, None, problems, with_logs=True)
            return [line.split("\t")[0] for line in problems]

        self.assertEqual(final(), ["RESULT WITHOUT LIBTEST'S OWN FILE"])
        # A result that does not say the recording switch was unset is no final evidence, also
        # when its command happens to hold the words.
        said = out / "connect-server--gate9_sample_program.tsv"
        said.write_text(re.sub(re.escape(named_evidence.JUDGED) + r" (place \S+ arch \S+) command", r"\1 command " + named_evidence.JUDGED + ";", text))
        self.assertEqual(final(), ["RESULT DOES NOT SAY THAT THE RECORDING SWITCH WAS UNSET"])
        said.write_text(text)
        (out / "logs").mkdir()
        (out / "logs" / "connect-server--gate9_sample_program.libtest.log").write_text(libtest)
        self.assertEqual(final(), [])
        for hand in ("m::fails\tfail", "m::never_finished\tfail"):  # a red test turned green by hand
            (out / "connect-server--gate9_sample_program.tsv").write_text(text.replace(hand, hand[:-4] + "pass"))
            self.assertEqual(final(), ["RESULT DIFFERS FROM LIBTEST'S OWN FILE"])
        (out / "connect-server--gate9_sample_program.tsv").write_text(text)
        (out / "logs" / "connect-server--gate9_sample_program.libtest.log").write_text(libtest.replace("failed m::fails", "ok m::fails"))
        self.assertEqual(final(), ["RESULT DOES NOT CARRY THE DIGEST OF LIBTEST'S OWN FILE"])

    def test_a_named_unit_test_makes_its_crates_library_required_even_with_a_short_name(self):
        root, read = self.tree('RUN = "cargo test -p connect-server --lib tests::short_one"', None)
        (root / "crates" / "connect-server" / "src").mkdir()
        (root / "crates" / "connect-server" / "src" / "lib.rs").write_text(
            "#[cfg(test)]\nmod tests {\n    #[test]\n    fn short_one() {}\n    #[test]\n    fn unnamed() { panic!() }\n}\n")
        self.assertEqual(set(named_evidence.named_libs(str(root))), {("connect-server", "lib")})
        lines, failures, _, _ = named_evidence.judge(str(root), read, {}, exact=self.exact)
        self.assertEqual([line for line in failures if "\tlib\t" in line],
                         ["PROGRAM MISSING\tconnect-server\tlib\tno result file; its unit test short_one is named in scripts/check-sample.py"])
        out = root / "results"
        (out / "connect-server--lib.tsv").write_text("# connect-server--lib\ntests::short_one\tfail\ntests::unnamed\tpass\n")
        _, failures, _, _ = named_evidence.judge(str(root), named_evidence.read_results([str(out)]), {}, exact=self.exact)
        self.assertEqual(failures, ["EVIDENCE RED\tconnect-server\tlib\ttests::short_one"])
        # A crate whose unit tests nobody names is not required.
        (root / "scripts" / "check-sample.py").write_text("RUN = 1\n")
        self.assertEqual(named_evidence.named_libs(str(root)), {})

    def test_the_runner_builds_each_crate_with_every_feature_a_bound_test_command_asks_for(self):
        import importlib.util
        import json
        import re
        spec = importlib.util.spec_from_file_location("run_named_evidence", SCRIPTS / "run-named-evidence.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        repo = SCRIPTS.parent
        ledger = json.loads((repo / "docs/developer/connect-orchestration-state-machine-plan.json").read_text())
        asked = {}
        for requirement in ledger["verification"]["requirements"]:
            for case in requirement["test_cases"]:
                found = re.search(r'^cargo test .*?-p (connect-[a-z-]+)(?: --features ([a-z,-]+))?', (case["binding"] or {}).get("command", ""))
                if found:
                    asked.setdefault(found.group(1), set()).update(filter(None, (found.group(2) or "").split(",")))
        self.assertGreater(len(asked), 5)
        for crate, features in sorted(asked.items()):
            self.assertLessEqual(features, set(runner.FEATURES.get(crate, "").split(",")) - {""}, crate)
        for crate, features in runner.FEATURES.items():
            declared = (repo / "crates" / crate / "Cargo.toml").read_text().split("[features]", 1)[1]
            for feature in features.split(","):
                self.assertRegex(declared, rf'(?m)^{feature}\s*=', f"{crate} has no feature {feature}")
        self.assertEqual(runner.command("connect-store", "lib", 1)[6:10], ["connect-store", "--features", "test-support", "--lib"])
        # The confirming run's own list uses the same table, and ends with the runner's final call.
        commands = [line for line in (SCRIPTS / "fixtures" / "confirming-run-commands.txt").read_text().splitlines()
                    if line and not line.startswith("#")]
        cargo = [line for line in commands if "cargo test " in line]
        self.assertEqual(len(cargo), 1)  # only what the last step does not run
        # What the list named until 2026-12-29 must still run, and the runner runs each as its command did.
        must = named_evidence.must_run(str(SCRIPTS.parent))
        self.assertEqual(len(must), 99)  # 87 then, eight since 2027-01-01, and the four SDK-HTTP programs
        self.assertEqual(len(set(must)), 99)
        listed = set(named_evidence.programs(str(SCRIPTS.parent)))
        for crate, program in must:
            self.assertIn((crate, program), listed)
            self.assertEqual(runner.command(crate, program, 1)[-1], "--test-threads=1")
        self.assertIn(("connect-store", "lib"), must)
        listing = subprocess.run([sys.executable, str(SCRIPTS / "run-named-evidence.py"), "--list"], capture_output=True, text=True,
                                 env={k: v for k, v in os.environ.items() if k != "CONNECT_TEST_RECORDS_SILENCE"}).stdout
        for crate, program in must:  # also one that nothing else names
            self.assertIn(" ".join(runner.command(crate, program, 1)), listing)
        self.assertIn(("connect-server", "gate6_canonical_webtransport"), must)
        for program in (("connect-server", "gate6_canonical_runtime"),
                        ("connect-server", "gate6_canonical_webtransport"),
                        ("connect-installation-conformance", "orchestration_qualification")):
            self.assertEqual(runner.ENVIRONMENT[program], {"RUST_MIN_STACK": "67108864"})
        for line in cargo:
            found = re.search(r'-p (\S+)(?: --features (\S+))?', line)
            self.assertEqual(found.group(2) or "", runner.FEATURES.get(found.group(1), ""), line)
            self.assertIn("--locked --offline --no-fail-fast", line)
        self.assertRegex(commands[-3], r'^python3 scripts/run-named-evidence\.py --place guest ')
        self.assertNotIn("--final", commands[-3])
        self.assertRegex(commands[-2], r'^python3 scripts/check-named-evidence-ran\.py --final --results \S+ --results \S+$')
        # The very last command fails when the run changed the tree, and passes on a clean one.
        self.assertIn("git status --porcelain", commands[-1])
        with tempfile.TemporaryDirectory() as folder:
            run = lambda *what: subprocess.run(list(what), cwd=folder, capture_output=True, text=True)
            run("git", "init", "-q")
            Path(folder, "kept.txt").write_text("a\n")
            run("git", "add", "kept.txt")
            run("git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-q", "-m", "one")
            self.assertEqual(run("sh", "-c", commands[-1]).returncode, 0)
            Path(folder, "kept.txt").write_text("b\n")
            changed = run("sh", "-c", commands[-1])
            self.assertEqual(changed.returncode, 1)
            self.assertIn("kept.txt", changed.stdout)
            run("git", "checkout", "-q", "--", "kept.txt")
            Path(folder, "new.txt").write_text("c\n")
            self.assertEqual(run("sh", "-c", commands[-1]).returncode, 1)
        # Not a checkout, or no git at all: the step fails and says so.
        with tempfile.TemporaryDirectory() as folder:
            outside = dict(os.environ, GIT_CEILING_DIRECTORIES=str(Path(folder).parent), GIT_DIR=str(Path(folder, "no-such.git")))
            answer = subprocess.run(["sh", "-c", commands[-1]], cwd=folder, capture_output=True, text=True, env=outside)
            self.assertEqual(answer.returncode, 1)
            self.assertIn("git could not say", answer.stdout)
            os.symlink("/bin/sh", os.path.join(folder, "sh"))  # a PATH with a shell and no git
            without = subprocess.run(["/bin/sh", "-c", commands[-1]], cwd=folder, capture_output=True, text=True,
                                     env={"PATH": folder})
            self.assertEqual(without.returncode, 1)
            self.assertIn("git could not say", without.stdout)
        whole = (SCRIPTS / "fixtures" / "confirming-run-commands.txt").read_text()
        self.assertNotRegex(whole, r'(?i)known failures? *=|list of known failures\n')
        self.assertIn("It knows no list of known failures.", whole)

    def test_a_list_of_known_failures_is_not_a_naming_file(self):
        self.assertIn("docs/developer/store-library-failures-8d768b72d.csv", named_evidence.NOT_NAMING)
        self.assertNotIn("docs/developer/store-library-failures-8d768b72d.csv", named_evidence.naming_files(str(SCRIPTS.parent)))

    def test_the_ledgers_not_run_sentence_goes_only_when_the_test_passed_in_the_runners_results(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location("record_last_run", SCRIPTS / "record-top-down-last-run.py")
        tool = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(tool)

        def case(name, command, selector, last_run=None):
            binding = {"command": command, "selector": selector}
            if last_run:
                binding["last_run"] = last_run
            return {"id": name, "binding": binding}

        cargo = "cargo test --locked --offline -p connect-server --features test-support --test gate9_sample_program "
        old = "Not run since the migration. Needs Firefox."
        ledger = {"verification": {"requirements": [{"test_cases": [
            case("A", cargo + "green", "fn green_case(", old),
            case("B", cargo + "red", "fn red_case(", old),
            case("C", cargo + "never", "fn never_listed("),
            case("D", cargo + "ignored", "fn ignored_case("),
            case("E", "cargo test -p connect-store --lib unit", "async fn unit_case(", old),
            case("F", "node --test --test-name-pattern '^browser\\ thing$' sdk/tests/x.test.mjs", "browser thing", old),
            case("G", "node --test --test-name-pattern '^other\\ thing$' sdk/tests/x.test.mjs", "other thing"),
            case("H", "python3 -m unittest discover -s scripts/tests -p t.py -k test_x", "def test_x(", old),
            case("I", "python3 scripts/check-sample.py", "def check("),
            {"id": "J", "binding": None},
        ]}]}}
        results = {PROGRAM: {"m::green_case": "pass", "m::red_case": "fail", "m::ignored_case": "ignored"},
                   ("connect-store", "lib"): {"tests::unit_case": "pass"}}
        logs = ["✔ browser thing (3ms)\n✖ other thing (1ms)\ntest_x (t.T.test_x) ... ok\n"]
        lines = tool.record(ledger, results, logs, COMMIT)
        self.assertEqual([line.split("\t")[:2] for line in lines], [
            ["CLEARED", "A"], ["KEPT", "B"], ["SET", "C"], ["SET", "D"], ["CLEARED", "E"], ["CLEARED", "F"], ["SET", "G"],
            ["CLEARED", "H"], ["LEFT ALONE", "I"]])
        bindings = {c["id"]: c["binding"] for c in ledger["verification"]["requirements"][0]["test_cases"]}
        self.assertEqual({name for name, b in bindings.items() if b and "last_run" in b}, {"B", "C", "D", "G"})
        self.assertEqual(bindings["B"]["last_run"], old)
        self.assertTrue(bindings["C"]["last_run"].startswith("Not run since the migration. The confirming run on 111111111 "))
        # Without logs the node and unittest rows are not cleared.
        self.assertEqual([line.split("\t")[0] for line in tool.record(ledger, results, [], COMMIT)][5:8], ["SET", "KEPT", "SET"])

    def test_switching_a_test_off_cannot_turn_the_run_green(self):
        results = f"{LONG}\tpass\nother_case\tignored\n"
        # An ignored test of a required program that is on no list fails, in the final run too.
        for final in (False, True):
            _, failures, _, _ = self.judge(NAMED, results, final=final)
            self.assertEqual(failures, ["EVIDENCE NOT RUN (ignored)\tconnect-server\tgate9_sample_program\tother_case"])
        # On the reviewed list with its reason, and named nowhere, it passes the final run.
        soak = {PROGRAM + ("other_case",): ("ignored-not-evidence", "soak test, one hour", "owner", "crates/x.rs:3", "")}
        lines, failures, _, _ = self.judge(NAMED, results, soak, final=True)
        self.assertEqual(failures, [])
        self.assertIn("IGNORED, not evidence\tconnect-server\tgate9_sample_program\tother_case\tsoak test, one hour", lines)
        # The same kind on a test that IS named as evidence fails: it needs its own run and log.
        named_one = {PROGRAM + (LONG,): ("ignored-not-evidence", "soak test", "owner", "crates/x.rs:1", "")}
        _, failures, _, _ = self.judge(NAMED + f"\nTEST = '{LONG}'", f"{LONG}\tignored\nother_case\tpass\n", named_one, final=True)
        self.assertEqual(len(failures), 1)
        self.assertIn("it needs ignored-by-design and its log", failures[0])
        # It never covers a red test, and a test that runs after all makes the line fail.
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tpass\nother_case\tfail\n", soak)
        self.assertEqual(failures, ["EVIDENCE RED\tconnect-server\tgate9_sample_program\tother_case"])
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tpass\nother_case\tpass\n", soak)
        self.assertTrue(any("BUT EXCEPTED AS ignored-not-evidence" in line for line in failures))
        # A program in which nothing ran never passes on such lines alone.
        both = {**soak, PROGRAM + (LONG,): ("ignored-not-evidence", "soak", "owner", "crates/x.rs:1", "")}
        _, failures, _, _ = self.judge(NAMED, f"{LONG}\tignored\nother_case\tignored\n", both)
        self.assertTrue(any(line.startswith("PROGRAM NO TEST RAN") for line in failures))

    def test_the_draft_of_ignored_lines_takes_reason_and_place_from_the_source(self):
        root, read = self.tree(NAMED, f"{LONG}\tpass\nm::soak_for_an_hour\tignored\nm::unknown_one\tignored\n")
        (root / "crates" / "connect-server" / "tests" / "gate9_sample_program.rs").write_text(
            f"#[test]\nfn {LONG}() {{}}\nmod m {{\n#[tokio::test]\n#[ignore = \"soak: one hour\"]\nasync fn soak_for_an_hour() {{}}\n}}\n")
        self.assertEqual(named_evidence.draft_ignored(str(root), read, {}), [
            "connect-server\tgate9_sample_program\tm::soak_for_an_hour\tignored-not-evidence\tsoak: one hour\tFILL IN: owner\t"
            "crates/connect-server/tests/gate9_sample_program.rs:5\t",
            "connect-server\tgate9_sample_program\tm::unknown_one\tignored-not-evidence\tFILL IN: 0 #[ignore] found for this name\t"
            "FILL IN: owner\tFILL IN\t"])

    def test_a_drafted_line_that_was_not_filled_in_is_refused(self):
        path = Path(tempfile.mkdtemp()) / "exceptions.tsv"
        path.write_text("connect-server\tp\tt\tignored-not-evidence\tsoak\tFILL IN: owner\tcrates/x.rs:1\t\n")
        with self.assertRaises(SystemExit) as refused:
            named_evidence.read_exceptions(str(path))
        self.assertIn("FILL IN", str(refused.exception))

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

    def test_a_split_run_takes_each_result_only_from_its_programs_place(self):
        assigned = {("connect-server", "here"): "guest", ("connect-store", "there"): "cloud"}
        head = "# {} commit " + COMMIT + " tree " + TREE + " listed 1 results " + "0" * 64 + " {}command cargo test\nt\tpass\n"
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "a.tsv").write_text(head.format("connect-server--here", "place guest arch aarch64 "))
            (root / "b.tsv").write_text(head.format("connect-store--there", "place guest arch aarch64 "))  # moved
            (root / "c.tsv").write_text(head.format("connect-store--nowhere", "place cloud arch x86_64 "))
            (root / "d.tsv").write_text(head.format("connect-server--unsaid", ""))
            problems = []
            read = named_evidence.read_results([folder], COMMIT, TREE, None, problems,
                                               assigned={**assigned, ("connect-server", "unsaid"): "guest"})
            self.assertEqual(sorted(read), [("connect-server", "here")])
            self.assertEqual(sorted(line.split("\t")[0] for line in problems),
                             ["RESULT NOT FROM ITS PLACE (cloud)", "RESULT NOT FROM ITS PLACE (guest)", "RESULT OF A PROGRAM WITHOUT A PLACE"])
            # A second result file for one program stops the check, whatever the folders.
            other = root / "second"
            other.mkdir()
            (other / "a.tsv").write_text(head.format("connect-server--here", "place guest arch aarch64 "))
            with self.assertRaises(SystemExit):
                named_evidence.read_results([folder, str(other)], COMMIT, TREE, None, [], assigned=assigned)

    def test_every_program_of_the_runner_has_exactly_one_place(self):
        assigned = named_evidence.places(str(SCRIPTS.parent))
        self.assertEqual(set(assigned.values()), {"guest", "cloud"})
        env = {k: v for k, v in os.environ.items() if k != "CONNECT_TEST_RECORDS_SILENCE"}
        runner = [sys.executable, str(SCRIPTS / "run-named-evidence.py"), "--list"]
        count = lambda more: sum(" cargo test " in " " + line for line in subprocess.run(
            runner + more, capture_output=True, text=True, env=env).stdout.splitlines())
        whole = count([])
        # A program in parts is one program with one command for each part.
        more = sum(len(rows) - 1 for rows in program_parts.read(str(SCRIPTS.parent)).values())
        self.assertEqual(whole, len(assigned) + more)
        self.assertEqual(count(["--place", "guest"]) + count(["--place", "cloud"]), whole)
        # Everything of the server and the service stays in the gate's own guest.
        self.assertTrue(all(place == "guest" for (crate, _), place in assigned.items() if crate in ("connect-server", "connect-service")))
        # The second place gets only what the written rule lets go: no judged wall-clock time, no guest fixture.
        from lib import confirming_places
        repo, known = str(SCRIPTS.parent), named_evidence.programs(str(SCRIPTS.parent))
        for (crate, program), place in sorted(assigned.items()):
            found = confirming_places.needs_the_guest(repo, crate, program, known[(crate, program)])
            self.assertEqual(place, "guest" if any(found) else "cloud", f"{crate}--{program}: clock {found[0]}, fixture {found[1]}")
        self.assertTrue(any(confirming_places.CLOCK.findall("assert!(started.elapsed() < Duration::from_secs(1));")))
        self.assertTrue(any(confirming_places.FIXTURE.findall('env::var("CONNECT_GATE6_AV_FIXTURE_DIR")')))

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
