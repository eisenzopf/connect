"""A transaction qualifies only on a whole, reviewed Linux run of the present sources."""
from copy import deepcopy
import json
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
checker = runpy.run_path(str(ROOT / "scripts/check-transaction-closure.py"))
code = checker["closure"].__globals__
collector = checker["COLLECTOR"]
SUITE = "transaction_costs"
TX = "TX-001"


def case(name, appends):
    return {"case": name, "appends": appends, "by_store": 0, "store_vm_steps": 0, "opening": False, "vm_steps": [90] * len(appends), "append_us": [70] * len(appends),
            "answered_us": 1200, "changed_rows": [3] * len(appends),
            "reads": 0, "writes": sum(appends), "journal_writes": sum(appends),
            "other": 0, "triggers": 0}


class Closure(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.folder = self.root / ".local/transaction-closure-1"
        self.folder.mkdir(parents=True)
        self.scope = checker["budgets"]()
        self.plan = {"description": "", "transactions": {TX: {"tests": [
            {"suite": SUITE, "test": "invitations::one", "shows": ["success", "replay", "refusal"]},
            {"suite": SUITE, "test": "invitations::two", "shows": ["recovery", "authorization"]}]}}}
        self.cases = [[case(f"{TX}/{path} first", budget) for path, budget in self.scope[TX].items()],
                      [case(f"{TX} replay after a restart", [])]]
        for path in checker["SOURCES"]:
            place = self.root / path if "." in path.rsplit("/", 1)[-1] else self.root / path / "file"
            place.parent.mkdir(parents=True, exist_ok=True)
            place.write_text("first\n")
        (self.root / checker["PLAN"]).write_text(json.dumps(self.plan))
        (self.root / ".gitignore").write_text(".local\n")
        self.git("init", "-q")
        self.commit()
        place = patch.dict(code, {"ROOT": self.root, "budgets": lambda: self.scope})
        place.start()
        self.addCleanup(place.stop)
        self.write()

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c",
                               "commit.gpgsign=false", *args], cwd=self.root, check=True, capture_output=True,
                              text=True).stdout.strip()

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "x")

    def write(self):
        program = f"/target/{SUITE}-0"
        (self.folder / "cargo.stderr").write_text("built\n")
        (self.folder / "cargo.jsonl").write_text(json.dumps(
            {"reason": "compiler-artifact", "executable": program, "profile": {"test": True}, "target": {
                "name": SUITE, "kind": ["test"], "src_path": f"/x/{collector['TESTS']}/{SUITE}.rs"}}) + "\n")
        sha = collector["sha"]
        self.tests = collector["selectors"](self.plan)
        self.report = {
            "complete": True, "build_exit": 0, "machine": "aarch64", "platform": "Linux-6-aarch64",
            "commit": self.git("rev-parse", "HEAD"), "plan_sha256": sha(self.root / checker["PLAN"]), "earlier": [],
            "build": collector["build_command"](self.tests), "binaries": {SUITE: "0" * 64},
            "build_logs": {n: sha(self.folder / n) for n in ("cargo.jsonl", "cargo.stderr")}, "runs": []}
        for number, ((suite, test), cases) in enumerate(zip(self.tests, self.cases, strict=True)):
            log = self.folder / f"{number:03}.{suite}.log"
            log.write_text("\n".join(
                ["running 1 test", f"test {test} ... ok", "", "successes:", "", f"---- {test} stdout ----",
                 *("MEASURED " + json.dumps(c) for c in cases), "", "successes:", f"    {test}", "",
                 "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 8 filtered out; finished in 1.00s"]))
            self.report["runs"].append({
                "suite": suite, "test": test, "exit": 0, "log": log.name, "sha256": sha(log),
                "command": [program, "--exact", test, "--include-ignored", "--show-output", "--test-threads=1", "--color=never"]})

    def judge(self):
        (self.folder / "results.json").write_text(json.dumps(self.report))
        return checker["judge"](self.folder, self.plan, self.scope)

    def refused(self, message):
        with self.assertRaisesRegex(ValueError, message):
            self.judge()

    def damaged(self, change, message):
        kept = deepcopy(self.cases)
        change(self.cases)
        self.write()
        self.refused(message)
        self.cases = kept
        self.write()

    def accept(self, receipt, **other):
        raw = json.dumps(receipt)
        (self.root / checker["RECEIPT"]).write_text(raw)
        said = [{"reviewer": "first", "said": "yes"}, {"reviewer": "second", "said": "yes"}]
        reviews = {"receipt_sha256": checker["digest"](raw.encode()), "author": "writer", "reviewers": said, **other}
        (self.root / checker["REVIEWS"]).write_text(json.dumps(reviews))

    def test_a_whole_reviewed_run_qualifies_its_transaction_only(self):
        self.accept(self.judge())
        self.assertEqual(checker["closure"](), {TX: ("Qualified, load owed", self.report["commit"])})
        self.commit()
        self.assertEqual(list(checker["closure"]()), [TX])

    def test_nothing_qualifies_without_a_receipt(self):
        self.assertEqual(checker["closure"](), {})

    def test_a_receipt_needs_two_other_reviewers(self):
        receipt = self.judge()
        yes = [{"reviewer": "first", "said": "yes"}]
        for reviewers in ([], yes, yes * 2, [*yes, {"reviewer": "writer", "said": "yes"}],
                          [*yes, {"reviewer": "second", "said": " "}]):
            self.accept(receipt, reviewers=reviewers)
            with self.assertRaisesRegex(ValueError, "Two other reviewers"):
                checker["closure"]()
        self.accept(receipt, receipt_sha256="0" * 64)
        with self.assertRaisesRegex(ValueError, "unreviewed"):
            checker["closure"]()

    def test_every_source_change_ends_the_receipt(self):
        self.accept(self.judge())
        self.commit()
        for path in checker["SOURCES"]:
            place = self.root / path if (self.root / path).is_file() else self.root / path / "file"
            before = place.read_text()
            place.write_text(before + "\n")
            with self.assertRaisesRegex(ValueError, "Measured before a change"):
                checker["closure"]()
            self.commit()
            with self.assertRaisesRegex(ValueError, "Measured before a change"):
                checker["closure"]()
            place.write_text(before)
            self.commit()
            checker["closure"]()

    def test_a_planted_cost_is_refused(self):
        def count(key, value):
            return lambda cases: cases[0][0].update({key: value})

        self.damaged(count("reads", 1), "Journal read")
        self.damaged(count("writes", 3), "Write outside")
        self.damaged(lambda c: c[0][0].update(triggers=1), "Trigger work")
        self.damaged(count("other", 1), "Other SQL")
        self.damaged(lambda c: c[0][0].update(vm_steps=[]), "No cost")
        self.damaged(lambda c: c[0][0].update(vm_steps=[0]), "No cost")
        self.damaged(lambda c: c[0][0].update(vm_steps=[0], by_store=1), "No cost")
        self.damaged(lambda c: c[0].__setitem__(0, case(c[0][0]["case"], [3])), "More than two writes")
        self.damaged(lambda c: c[0].__setitem__(0, case(c[0][0]["case"], [2, 2])), "not measured at its budget")
        self.damaged(lambda c: c[1].__setitem__(0, case(f"{TX} replay after a restart", [1])), "A write without a path")

    def test_every_line_of_a_path_keeps_to_its_budget(self):
        path, budget = next(iter(self.scope[TX].items()))
        self.cases[1].append(case(f"{TX}/{path} second", budget))
        self.write()
        self.judge()
        for appends in (budget + [2], budget[:-1], [1] * (len(budget) + 1)):
            self.damaged(lambda c: c[1].append(case(f"{TX}/{path} third", appends)), "beyond its budget")

    def test_a_write_names_its_path(self):
        for name in ("second sending by a new member", "replay", "idle", "refusal"):
            self.damaged(lambda c: c[1].append(case(f"{TX} {name}", [2, 2, 2])), "A write without a path")

    def test_only_a_start_is_free_of_limits_and_every_start_is_alike(self):
        setup = {"opening": True, "reads": 99, "other": 9, "triggers": 7}
        for name in (f"{TX} replay", f"{TX} start of the call", f"{TX} restart after a crash"):
            self.damaged(lambda c: c[1].append({**case(name, []), **setup}), "Not a start of a server")
        starts = [{**case(f"{TX} {name}", []), **setup} for name in ("next start", "start after a crash")]
        self.cases[1] += starts
        self.write()
        self.judge()
        for what in ("other", "triggers"):
            self.damaged(lambda c: c[1][-1].update({what: 10}), "different set-up")

    def test_a_missing_path_or_repeat_is_refused(self):
        self.damaged(lambda c: c[0].pop(), "not measured at its budget")
        self.damaged(lambda c: c[1].pop(), "no measured repeat")

    def test_ended_calls_count_by_their_own_paths(self):
        scope = {"TX-012": {"JRN-033": [1, 2]}, "TX-004": {"JRN-008": [1, 2]}}
        paths = "JRN-033+JRN-008"
        self.assertEqual(checker["parts"](case(f"TX-012/{paths} close", [1, 1, 2, 2]), paths, scope),
                         [("JRN-033", [1, 2])])
        both = {"TX-004": {"JRN-007": [2], "JRN-008": [1, 2]}, "TX-012": {"JRN-033": [1, 2]}}
        self.assertEqual(checker["parts"](case("TX-004/JRN-007+JRN-008+JRN-008 end", [1, 1, 2, 2, 2]),
                                          "JRN-007+JRN-008+JRN-008", both), [("JRN-007", [2]), ("JRN-008", [1, 2])])
        for appends in ([1, 2], [1, 1, 2, 2, 2]):
            with self.assertRaisesRegex(ValueError, "Other appends"):
                checker["parts"](case(f"TX-012/{paths} close", appends), paths, scope)
        with self.assertRaisesRegex(ValueError, "Unknown path"):
            checker["parts"](case("TX-012/JRN-033+JRN-099 close", [1, 2]), "JRN-033+JRN-099", scope)

    def test_only_a_planned_case_reads_the_journal_and_only_as_often(self):
        reading = {**case(f"{TX} delivery", []), "path": None, "reads": 3}
        checker["check_case"](reading, {reading["case"]: {"count": 3}})
        for reads in ({}, {reading["case"]: {"count": 2}}, {"another": {"count": 3}}):
            with self.assertRaisesRegex(ValueError, "Journal read"):
                checker["check_case"](reading, reads)

    def test_planned_reads_name_their_statements_and_the_reason(self):
        item = self.plan["transactions"][TX]
        good = {"count": 3, "statements": ["SELECT 1"], "why": "delivery"}
        item["reads"] = {f"{TX} delivery": good}
        checker["check_plan"](self.plan, self.scope)
        for wrong in ({"count": 3}, {**good, "statements": []}, {**good, "why": " "}, {**good, "count": 0}):
            item["reads"] = {f"{TX} delivery": wrong}
            with self.assertRaisesRegex(ValueError, "Wrong journal reads"):
                checker["check_plan"](self.plan, self.scope)

    def test_an_absent_path_counts_until_it_is_taken_or_its_code_changes(self):
        path, other = list(self.scope[TX])
        kept = f"{TX}/{other} first"
        gap = {"why": "two writes always", "file": "crates/file", "code": "first", "case": kept}
        self.plan["transactions"][TX]["absent"] = {path: gap}
        (self.root / checker["PLAN"]).write_text(json.dumps(self.plan))
        self.commit()
        taken = self.cases[0].pop(0)
        self.write()
        self.judge()
        self.damaged(lambda c: c[0].append(taken), "is taken after all")
        self.damaged(lambda c: c[0].append(case(f"{TX}/{path}+{path} twice", self.scope[TX][path] * 2)),
                     "is taken after all")
        gap["case"] = f"{TX} never measured"
        with self.assertRaisesRegex(ValueError, "nothing measured without"):
            checker["qualify"](self.plan, [
                {"suite": s, "test": t, "measured": c} for (s, t), c in zip(self.tests, self.cases)], self.scope)
        gap["code"] = "gone"
        with self.assertRaisesRegex(ValueError, "has changed"):
            checker["check_plan"](self.plan, self.scope)

    def test_a_deviation_never_qualifies(self):
        log = self.folder / self.report["runs"][0]["log"]
        name = self.cases[0][0]["case"]
        log.write_text(log.read_text() + "\nDEVIATION " + json.dumps({"case": name, "planned": [1]}))
        self.report["runs"][0]["sha256"] = collector["sha"](log)
        self.refused("Beyond its plan")
        self.plan["transactions"][TX]["open"] = "more appends than planned"
        (self.root / checker["PLAN"]).write_text(json.dumps(self.plan))
        self.commit()
        self.write()
        self.accept(self.judge())
        self.assertEqual(checker["closure"](), {})

    def test_a_saved_refusal_is_one_private_row(self):
        for name, writes, good in ((f"{TX} saved refusal of a stranger", [1], True), (f"{TX} refusal", [], True),
                                   (f"{TX} saved refusal of a stranger", [2], False), (f"{TX} refusal", [1], False)):
            one = {**case(name, writes), "path": None}
            if good:
                checker["check_case"](one, {})
            else:
                with self.assertRaisesRegex(ValueError, "A write without a path"):
                    checker["check_case"](one, {})

    def test_a_plan_must_show_everything(self):
        self.plan["transactions"][TX]["tests"][1]["shows"].remove("authorization")
        with self.assertRaisesRegex(ValueError, "does not show authorization"):
            checker["check_plan"](self.plan, self.scope)

    def test_another_capture_is_refused(self):
        for key, value, message in (("machine", "x86_64", "different Linux"), ("complete", False, "different Linux"),
                                    ("error", "stopped", "different Linux"), ("plan_sha256", "0", "Another plan"),
                                    ("build", ["cargo"], "cargo selection")):
            self.write()
            self.report[key] = value
            self.refused(message)

    def test_another_run_is_refused(self):
        for key, value, message in (("exit", 101, "exact test"), ("exit", None, "exact test"),
                                    ("command", ["/old/program"], "exact test"), ("sha256", "0", "Changed log")):
            self.write()
            self.report["runs"][0][key] = value
            self.refused(message)
        self.write()
        self.report["runs"].pop()
        self.refused("zip")

    def test_an_ignored_filtered_or_skipped_test_is_refused(self):
        log = self.folder / self.report["runs"][0]["log"]
        good = log.read_text()
        for old, new, message in (("... ok", "... ignored", "exact passing"), ("1 passed", "0 passed", "exact passing"),
                                  ("running 1 test", "running 0 tests", "exact passing"),
                                  ("MEASURED", "skipped: no network\nMEASURED", "Skipped")):
            log.write_text(good.replace(old, new, 1))
            self.report["runs"][0]["sha256"] = collector["sha"](log)
            self.refused(message)

    def test_a_failure_before_this_run_stays_visible(self):
        older = self.folder.parent / "transaction-closure-0"
        older.mkdir()
        (older / "results.json").write_text(json.dumps({
            "commit": self.report["commit"], "complete": False, "started": 1,
            "runs": [{"suite": SUITE, "test": "invitations::one", "exit": 101}]}))
        found = collector["earlier"](self.folder.parent, self.report["commit"], self.folder)
        self.assertEqual(found, [{"started": 1, "complete": False, "failed": [SUITE + "::invitations::one"]}])


if __name__ == "__main__":
    unittest.main()
