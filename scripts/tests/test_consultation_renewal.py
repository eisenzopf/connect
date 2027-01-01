"""A renewed capture must observe again what the earlier receipts observed."""
from copy import deepcopy
import json
from pathlib import Path
import runpy
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
checker = runpy.run_path(str(ROOT / "scripts/check-consultation-proof.py"))
collector = checker["COLLECTOR"]


class Renewal(unittest.TestCase):
    def setUp(self):
        self.proof = json.loads(checker["PROOF"].read_text())
        extra = [self.proof[name] for name in ("supplement", "linked", "settled", "revoked")]
        earlier = [item["linux"] for item in [*extra, *self.proof["additional"]]]
        runs = {}
        for linux in earlier:
            for run in linux["runs"]:
                suite, selector = run["suite"], run["selector"]
                runs[suite, selector] = {**run, "source": collector["binding"](suite, selector, collector["RENEWED"])}
        # No earlier capture has the tests of the write lock.
        for suite, names in collector["ORDERED"].items():
            for selector in names:
                lines = {"ORCH-CONSULT/session.consult-durable": [9], "ORCH-CONSULT/consult.reserved": [10]}
                runs[suite, selector] = {"suite": suite, "selector": selector, "sha256": "0" * 64, "decision_lines": lines,
                                         "source": collector["binding"](suite, selector, collector["RENEWED"])}
        order = [(suite, selector) for suite, names in collector["RENEWED"].items() for selector in names]
        self.assertEqual(runs.keys(), set(order))
        files = {str(collector["TESTS"] / f"{suite}.rs") for suite in collector["RENEWED"]}
        files |= {run["source"].split("#")[0] for run in runs.values()} | checker["RENEWED_CALLERS"]
        self.linux = {"case_set": "renewed", "commit": "a" * 40, "runs": [runs[key] for key in order],
                      "binaries": dict.fromkeys(collector["RENEWED"], "0" * 64),
                      "inputs": {p: self.sha(p) for p in ("Cargo.lock", "orchestration/connect.yaml")},
                      "sources": {p: self.sha(p) for p in files}}
        self.live = {row for run in self.linux["runs"] for row in run["decision_lines"]}
        self.required = checker["observed_on_linux"](self.proof)

    @staticmethod
    def sha(path):
        return checker["digest"]((ROOT / path).read_bytes())

    def rows(self, linux):
        return checker["renewed_rows"](linux, self.live, self.required)

    def refuse(self, damage, message):
        linux = deepcopy(self.linux)
        damage(linux)
        with self.assertRaisesRegex(ValueError, message):
            self.rows(linux)
            checker["sources_current"](linux, historical=False)

    def test_every_earlier_row_is_observed_again(self):
        self.assertLessEqual(self.required, self.rows(self.linux).keys())
        checker["sources_current"](self.linux, historical=False)

    def test_a_missing_case_row_or_source_is_refused(self):
        self.refuse(lambda d: d["runs"].pop(), "Incomplete")
        self.refuse(lambda d: d["runs"].append(d["runs"][0]), "Incomplete")
        self.refuse(lambda d: d["sources"].popitem(), "inventory")
        self.refuse(lambda d: d["binaries"].popitem(), "suites")
        self.refuse(lambda d: d.update(case_set="settled"), "case set")

    def test_a_row_that_no_longer_appears_is_named(self):
        row = "ORCH-CONSULT/late-reservation"

        def drop(linux):
            for run in linux["runs"]:
                run["decision_lines"].pop(row, None)
        self.refuse(drop, "Not observed again: .*late-reservation")

    def test_the_order_of_a_linked_handoff_still_counts(self):
        def reverse(linux):
            run = next(r for r in linux["runs"] if r["suite"] == "behaviour_linked_handoff")
            run["decision_lines"] = {row: [100 - n[0]] for row, n in run["decision_lines"].items()}
        self.refuse(reverse, "linked consultation")

    def test_no_reviewed_exemption_covers_a_renewed_run(self):
        for _, path in checker["REVIEWED_DRIFT"]:
            self.refuse(lambda d, path=path: d["sources"].update({path: "0" * 64}), "Stale consultation binding")

    def test_an_unpinned_renewal_is_refused(self):
        self.proof["renewed"] = {"rows": {}, "linux": self.linux}
        with self.assertRaisesRegex(ValueError, "unreviewed renewed"):
            checker["verify"](self.proof, self.live)


HEAD = "b" * 40
TREES = dict.fromkeys(checker["PRODUCT"], "c" * 40)


class Judging(unittest.TestCase):
    """A small false capture. Nothing is built, and no server runs."""

    def setUp(self):
        Renewal.setUp(self)
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        code = checker["renewal"].__globals__
        for name, stand_in in (("tested_digest", lambda commit, path: Renewal.sha(path)),
                               ("trees", lambda revision: dict(TREES)), ("product_current", lambda linux: None)):
            place = patch.dict(code, {name: stand_in})
            place.start()
            self.addCleanup(place.stop)
        built = {suite: f"/target/{suite}-0" for suite in collector["RENEWED"]}
        (self.folder / "cargo.stderr").write_text("built\n")
        (self.folder / "cargo.jsonl").write_text("".join(json.dumps(
            {"reason": "compiler-artifact", "executable": path, "profile": {"test": True},
             "target": {"name": suite, "kind": ["test"], "src_path": f"/x/{collector['TESTS']}/{suite}.rs"}}) + "\n"
            for suite, path in built.items()))
        build = ["cargo", "test", "--locked", "-p", "connect-server", "--features", "test-support,fault-injection", "--no-run",
                 "--message-format=json"]
        for suite in built:
            build += ["--test", suite]
        master = "docs/developer/connect-contract-master.html"
        callers = checker["RENEWED_CALLERS"]
        self.report = {
            "case_set": "renewed", "commit": HEAD, "complete": True, "machine": "aarch64",
            "platform": "Linux-6-aarch64", "build": build, "build_exit": 0, "binaries": self.linux["binaries"],
            "environment": {"RUST_LOG": collector["TARGET"] + "=debug"},
            "inputs": {**self.linux["inputs"], master: self.sha(master)},
            "sources": {p: s for p, s in self.linux["sources"].items() if p not in callers},
            "build_logs": {n: self.sha(self.folder / n) for n in ("cargo.jsonl", "cargo.stderr")}, "runs": []}
        for number, run in enumerate(self.linux["runs"]):
            suite, selector = run["suite"], run["selector"]
            log, rows = self.log(selector, run["decision_lines"], f"consult-{number}")
            name = f"{suite}.{selector}.log"
            (self.folder / name).write_text(log)
            self.report["runs"].append({
                "suite": suite, "selector": selector, "source": run["source"], "log": name, "exit": 0,
                "command": [built[suite], "--exact", selector, "--show-output", "--test-threads=1", "--color=never"],
                "decision_lines": rows, "sha256": self.sha(self.folder / name)})

    sha = staticmethod(Renewal.sha)

    @staticmethod
    def log(selector, decisions, original):
        head = ["running 1 test", f"test {selector} ... ok", "", "successes:", "", f"---- {selector} stdout ----"]
        order = sorted((line, row) for row, lines in decisions.items() for line in lines)
        body = [f'DEBUG {collector["TARGET"]}: The Session decided original={original} row="{row}" asked=false'
                for _, row in order]
        tail = ["", "successes:", f"    {selector}", "",
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 9 filtered out; finished in 1.0s"]
        rows = {}
        for number, (_, row) in enumerate(order, len(head) + 1):
            rows.setdefault(row, []).append(number)
        return "\n".join(head + body + tail) + "\n", rows

    def judge(self):
        (self.folder / "results.json").write_text(json.dumps(self.report))
        return checker["renewal"](self.folder, self.proof, self.live)

    def refused(self, message):
        with self.assertRaisesRegex(ValueError, message):
            self.judge()

    def edit(self, old, new):
        """Change the first log and let the report agree with the changed file."""
        run = self.report["runs"][0]
        path = self.folder / run["log"]
        self.assertIn(old, path.read_text())
        path.write_text(path.read_text().replace(old, new))
        run["sha256"] = self.sha(path)

    def test_a_whole_capture_is_offered_with_its_product(self):
        found = self.judge()
        self.assertEqual(found["linux"]["trees"], TREES)
        self.assertLessEqual(self.required, found["rows"].keys())
        self.assertNotIn(str(self.folder), json.dumps(found))

    def test_another_machine_is_refused(self):
        self.report["machine"] = "x86_64"
        self.refused("Incomplete or different")

    def test_an_incomplete_report_is_refused(self):
        self.report["complete"] = False
        self.refused("Incomplete or different")

    def test_a_report_with_an_error_is_refused(self):
        self.report["error"] = "stopped"
        self.refused("Incomplete or different")

    def test_a_failed_or_ignored_test_is_refused(self):
        selector = self.report["runs"][0]["selector"]
        good = (self.folder / self.report["runs"][0]["log"]).read_text()
        for old, new in ((f"test {selector} ... ok", f"test {selector} ... FAILED"),
                         (f"test {selector} ... ok", f"test {selector} ... ignored"),
                         ("0 failed", "1 failed"), ("0 ignored", "1 ignored")):
            self.edit(old, new)
            self.refused("one exact passing")
            (self.folder / self.report["runs"][0]["log"]).write_text(good)

    def test_a_run_that_did_not_exit_cleanly_is_refused(self):
        self.report["runs"][0]["exit"] = 101
        self.refused("Wrong exact test")

    def test_another_build_is_refused(self):
        for features in ("test-support", "test-support,fault-injection,memory-diagnostics"):
            self.report["build"][6] = features
            self.refused("Wrong cargo selection")

    def test_the_earlier_captures_keep_their_own_build(self):
        command = collector["build_command"](collector["LINKED"])
        self.assertEqual(command[6], "test-support")
        report = {"case_set": "linked", "inputs": self.report["inputs"], "build": command}
        checker["selection"](report, collector["LINKED"])
        command[6] = "test-support,fault-injection"
        with self.assertRaisesRegex(ValueError, "Wrong cargo selection"):
            checker["selection"](report, collector["LINKED"])

    def test_another_executable_is_refused(self):
        self.report["runs"][3]["command"][0] = "/old/behaviour_consultation_answer-1"
        self.refused("Wrong tested executable")

    def test_a_changed_log_is_refused(self):
        with (self.folder / self.report["runs"][-1]["log"]).open("a") as log:
            log.write("one more line\n")
        self.refused("Wrong server log")

    def test_a_changed_build_log_is_refused(self):
        (self.folder / "cargo.stderr").write_text("other\n")
        self.refused("Wrong build log")

    def test_other_inputs_are_refused(self):
        for damage in (lambda d: d.pop("Cargo.lock"), lambda d: d.update({"README.md": "0" * 64})):
            inputs = dict(self.report["inputs"])
            damage(self.report["inputs"])
            self.refused("Wrong captured inputs")
            self.report["inputs"] = inputs


class Product(unittest.TestCase):
    """Any later change to what the server is built from ends the receipt."""

    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        for name in checker["PRODUCT"]:
            path = self.root / name if "." in name else self.root / name / "file"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("first\n")
        (self.root / "docs").mkdir()
        self.git("init", "-q")
        self.commit()
        place = patch.dict(checker["trees"].__globals__, {"ROOT": self.root})
        place.start()
        self.addCleanup(place.stop)
        self.linux = {"trees": checker["trees"]("HEAD")}

    def git(self, *args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false",
                        *args], cwd=self.root, check=True, capture_output=True)

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "x")

    def test_receipts_and_pages_may_follow(self):
        (self.root / "docs/receipt.json").write_text("{}")
        checker["product_current"](self.linux)
        self.commit()
        checker["product_current"](self.linux)

    def test_a_product_change_ends_it(self):
        for name in checker["PRODUCT"]:
            path = self.root / name if "." in name else self.root / name / "file"
            path.write_text("second\n")
            with self.assertRaisesRegex(ValueError, "predates a change"):
                checker["product_current"](self.linux)
            self.commit()
            with self.assertRaisesRegex(ValueError, "predates a change"):
                checker["product_current"](self.linux)
            path.write_text("first\n")
            self.commit()
            checker["product_current"](self.linux)
        (self.root / "crates/new.rs").write_text("")
        with self.assertRaisesRegex(ValueError, "predates a change"):
            checker["product_current"](self.linux)


if __name__ == "__main__":
    unittest.main()
