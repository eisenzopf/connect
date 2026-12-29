"""Synthetic named-evidence receipts. No product tests or builds."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import guest_dedicated, named_evidence, single_guest, single_guest_scope as scope

spec = importlib.util.spec_from_file_location("runner", SCRIPTS / "run-named-evidence.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
COMMIT, TREE = "1" * 40, "2" * 40
EXCEPTIONS = named_evidence.read_exceptions(SCRIPTS / "fixtures/named-evidence-exceptions.tsv")
PLACES = {("sample", "a"): "guest", ("sample", "b"): "cloud"}


def dedicated_logs(folder):
    check = guest_dedicated.components()
    ic = guest_dedicated.incoming_calls
    refusal = folder / ic.REFUSAL_LOG
    refusal.parent.mkdir(parents=True)
    names = ic.refusal_names(ic.load_clauses())
    refusal.write_text(f"# commit {COMMIT} tree {TREE} run {folder.name}\n# cargo exits [0]\n"
                       + "".join(f"test {name} ... ok\n" for name in names)
                       + "test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out\n")
    cases = []
    target = guest_dedicated.AV_PROGRAM[1]
    for index, selector in enumerate(guest_dedicated.av_cases(EXCEPTIONS)):
        directory = folder / f"av-{index}"
        directory.mkdir()
        log = directory / "test.log"
        log.write_text(f"test {selector} ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out\n")
        case = dict(test=selector, passed=True, target=target, ignored_selector=True, guest_run=folder.name,
                    binary_sha256="a" * 64, source=COMMIT, archive_log_sha256=check.digest(log),
                    source_lock_sha256=check.digest(check.ROOT / "dependencies/source-lock.json"),
                    exit_code=0, timed_out=False, interrupted=False, fault=None, outer_group_drained=True,
                    fixture_child_joined=True, custody=dict(original_supervisor_joined=True,
                                                           original_workers_joined=True, forced=False))
        (directory / "receipt.json").write_text(json.dumps(case))
        cases.append(dict(case, receipt_sha256=check.digest(directory / "receipt.json")))
    summary = {"scratch": "synthetic", "listed_binary_sha256": "a" * 64, "targets": {target: {"cases": cases}}}
    with patch.object(check.subprocess, "check_output", return_value=TREE):
        check.write_cases_log(SCRIPTS.parent, COMMIT, summary, guest_folder=folder)


class GuestTests(unittest.TestCase):
    def test_only_local_ubuntu_2404_on_arm(self):
        for system, cpu, distro, version, env in [
            ("Darwin", "arm64", "ubuntu", "24.04", {}),
            ("Linux", "x86_64", "ubuntu", "24.04", {}),
            ("Linux", "aarch64", "debian", "24.04", {}),
            ("Linux", "aarch64", "ubuntu", "22.04", {}),
            ("Linux", "aarch64", "ubuntu", "24.04", {"CI": "1"}),
            ("Linux", "aarch64", "ubuntu", "24.04", {}),
        ]:
            with patch.dict(os.environ, env, clear=True), patch.object(single_guest.platform, "system", return_value=system), \
                    patch.object(single_guest.platform, "machine", return_value=cpu), \
                    patch.object(single_guest.platform, "freedesktop_os_release", create=True,
                                 return_value={"ID": distro, "VERSION_ID": version}):
                if (system, cpu, distro, version, env) == ("Linux", "aarch64", "ubuntu", "24.04", {}):
                    single_guest.require_guest()
                else:
                    with self.assertRaises(SystemExit):
                        single_guest.require_guest()

    def test_whole_run_and_libtest_digests(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(single_guest, "require_guest"):
            root = Path(folder)
            run = single_guest.start(root)
            folder = root / run
            dedicated_logs(folder)
            with self.assertRaises(SystemExit):
                single_guest.start(root)
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
            (root / "logs").mkdir()
            files = {}
            for crate, program in PLACES:
                log = b"ok t\n"
                name = f"{crate}--{program}"
                (root / "logs" / (name + ".libtest.log")).write_bytes(log)
                text = runner.result_file(crate, program, COMMIT, TREE, ["t"], {"t": "pass"}, "cargo test",
                                          hashlib.sha256(log).hexdigest(), guest_run=run)
                (root / (name + ".tsv")).write_text(text)
                files[name + ".tsv"] = hashlib.sha256(text.encode()).hexdigest()
            single_guest.finish(root, run, files, False, EXCEPTIONS, COMMIT, TREE)
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
            single_guest.finish(root, run, files, True, EXCEPTIONS, COMMIT, TREE)
            assigned, actual = single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
            self.assertEqual(actual, folder.resolve())
            receipt = root / single_guest.RECEIPT
            saved = receipt.read_text()
            altered = json.loads(saved)
            self.assertEqual(altered["not_run_macos"], scope.not_run())
            altered["not_run_macos"]["sample--a"] = ["t"]
            receipt.write_text(json.dumps(altered))
            with self.assertRaisesRegex(SystemExit, "macOS-only inventory"):
                single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
            receipt.write_text(saved)
            for path in guest_dedicated.LOGS:
                log = folder / path
                original = log.read_text()
                log.write_text(original + "# substituted\n")
                with self.assertRaises(SystemExit):
                    single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
                for changed in (original.replace(run, "stale"), original.replace(COMMIT, "old"),
                                original.replace("... ok", "... FAILED"), original.splitlines()[0]):
                    log.write_text(changed)
                    with self.assertRaises(SystemExit):
                        single_guest.finish(root, run, files, True, EXCEPTIONS, COMMIT, TREE)
                log.unlink()
                with self.assertRaises(SystemExit):
                    single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
                log.write_text(original)
            problems = []
            read = named_evidence.read_results([str(root)], COMMIT, TREE, None, problems, with_logs=True, assigned=assigned)
            self.assertEqual(problems, [])
            self.assertEqual(set(read), set(PLACES))
            self.assertFalse(named_evidence.read_results([str(root)], COMMIT, TREE, None, [], with_logs=True, assigned=PLACES))
            path = root / "sample--a.tsv"
            original = path.read_text()
            path.write_text(original.replace("cargo test", "cargo test changed"))
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
            for old, new in [(run, "f" * 32), ("Linux", "Darwin"), ("aarch64", "x86_64"),
                             ("single-guest", "guest"), (single_guest.stamp(run), "place guest arch aarch64")]:
                path.write_text(original.replace(old, new))
                files[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
                single_guest.finish(root, run, files, True, EXCEPTIONS, COMMIT, TREE)
                with self.assertRaises(SystemExit):
                    single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
            path.unlink()
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)

    def test_every_original_av_capture_and_receipt_must_survive_unchanged(self):
        with tempfile.TemporaryDirectory() as td, patch.object(single_guest, "require_guest"):
            root = Path(td)
            run = single_guest.start(root)
            folder = root / run
            dedicated_logs(folder)

            def hashes():
                return guest_dedicated.digests(folder.resolve(), EXCEPTIONS, COMMIT, TREE)

            expected = hashes()
            self.assertEqual(len(expected), 12)
            for index in range(5):
                for filename in ("test.log", "receipt.json"):
                    path = folder / f"av-{index}" / filename
                    original = path.read_bytes()
                    path.unlink()
                    with self.subTest(missing=path), self.assertRaises(SystemExit):
                        hashes()
                    path.write_bytes(b"changed")
                    with self.subTest(changed=path), self.assertRaises(SystemExit):
                        hashes()
                    path.write_bytes(original)
            path = folder / "av-2/receipt.json"
            original = json.loads(path.read_text())
            for key, bad in (("guest_run", "old"), ("source", "old"), ("source_lock_sha256", "old"),
                             ("target", "another"), ("test", "another"), ("ignored_selector", False),
                             ("archive_log_sha256", "0"*64), ("binary_sha256", "0"*64), ("passed", False),
                             ("interrupted", True), ("timed_out", True), ("fault", "problem"), ("exit_code", 1),
                             ("fixture_child_joined", False), ("outer_group_drained", False),
                             ("custody", original["custody"] | {"forced": True})):
                path.write_text(json.dumps(original | {key: bad}))
                with self.subTest(field=key), self.assertRaises(SystemExit):
                    hashes()
            path.write_text(json.dumps(original) + "\n")
            with self.assertRaises(SystemExit):
                hashes()

    def test_cargo_artifact_cannot_change_between_listing_and_seal(self):
        with tempfile.TemporaryDirectory() as td:
            folder = Path(td)
            binary = folder / "cargo-binary"
            binary.write_bytes(b"listed")
            listed = guest_dedicated.binary_digest(binary)
            binary.write_bytes(b"replacement")
            check = guest_dedicated.components()
            with patch.object(guest_dedicated, "components", return_value=check), \
                    patch.object(check, "source_identity", return_value=(COMMIT, "lock")), \
                    patch.object(guest_dedicated, "inputs", return_value={}), \
                    patch.object(tempfile, "mkdtemp", return_value=td), \
                    self.assertRaisesRegex(ValueError, "compiler receipt"):
                guest_dedicated.av(SCRIPTS.parent, folder, binary, listed, EXCEPTIONS, COMMIT)

    def test_phone_hook_needs_the_successful_exit_and_one_complete_summary(self):
        with tempfile.TemporaryDirectory() as td:
            folder = Path(td).resolve() / ("3" * 32)
            dedicated_logs(folder)
            refusal = folder / guest_dedicated.incoming_calls.REFUSAL_LOG
            original = refusal.read_text()
            summary = original.splitlines()[-1]
            for changed in (original.replace("[0]", "[1]"), original.replace(summary, ""),
                            original + summary, original.replace("2 passed", "1 passed"),
                            original.replace("0 failed", "1 failed"), original.replace("0 ignored", "1 ignored")):
                refusal.write_text(changed)
                with self.assertRaises(SystemExit):
                    guest_dedicated.digests(folder, EXCEPTIONS, COMMIT, TREE)

    def test_only_the_assigned_ignored_cases_are_dedicated(self):
        av = guest_dedicated.av_cases(EXCEPTIONS)
        self.assertEqual(len(av), 5)
        self.assertTrue(all("::av::" in name for name in av))
        phone = {name for (_, _, name), row in EXCEPTIONS.items()
                 if row[0] == "ignored-by-design" and row[3] == guest_dedicated.incoming_calls.REFUSAL_LOG}
        ic = guest_dedicated.incoming_calls
        self.assertEqual(phone, set(ic.refusal_names(ic.load_clauses())))
        self.assertEqual(len(phone), 2)

    def test_dedicated_av_log_is_new_and_run_scoped(self):
        check = guest_dedicated.components()
        with tempfile.TemporaryDirectory() as td, patch.object(check.subprocess, "check_output", return_value=TREE):
            root = Path(td)
            old = root / check.CASES_LOG
            old.parent.mkdir(parents=True)
            old.write_text("old")
            folder = root / ("a" * 32)
            summary = {"scratch": "example", "listed_binary_sha256": "e" * 64, "targets": {"webtransport": {"cases": [
                {"test": "case", "passed": True, "archive_log_sha256": "0" * 64, "receipt_sha256": "b" * 64}]}}}
            log = check.write_cases_log(root, COMMIT, summary, guest_folder=folder)
            self.assertEqual(log, folder / guest_dedicated.AV_LOG)
            self.assertTrue(log.read_text().splitlines()[0].endswith(" run " + folder.name))
            self.assertIsNone(named_evidence.dedicated_log_shows(log.read_text(), "case", COMMIT, TREE))
            with self.assertRaises(FileExistsError):
                check.write_cases_log(root, COMMIT, summary, guest_folder=folder)
            self.assertEqual(old.read_text(), "old")

    def test_overrides_and_incomplete_or_substitute_hooks_fail(self):
        def rejected(script, *args):
            result = subprocess.run([sys.executable, str(SCRIPTS / script), "--single-guest", *args],
                                    capture_output=True, text=True,
                                    env={k: v for k, v in os.environ.items() if k != "CONNECT_TEST_RECORDS_SILENCE"})
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("--single-guest", result.stderr)
        for args in [[], ["--before-final", "true"], ["--before-final", guest_dedicated.HOOK + " || true"],
                     ["--before-final", guest_dedicated.HOOK, "--before-final", guest_dedicated.HOOK]]:
            rejected("run-named-evidence.py", *args)
        for args in [["--log-root", "old"], ["--repo", "other"], ["--commit", COMMIT, "--tree", TREE],
                     ["--exceptions", "other.tsv"]]:
            rejected("check-named-evidence-ran.py", "--final", "--results", "out", *args)

    def test_only_the_pinned_ignored_macos_load_case_is_allowed(self):
        results = {scope.SECRETS: dict.fromkeys(scope.LINUX, "pass"),
                   scope.RETIREMENT: {**dict.fromkeys(scope.LISTENERS, "pass"), scope.LOAD: "ignored"}}
        _, named, _ = named_evidence.named(SCRIPTS.parent, results)
        self.assertEqual(scope.check(SCRIPTS.parent, results, named, {}), [])
        for program, names in results.items():
            for test, expected in names.items():
                for state in ("fail", "ignored", "pass", None):
                    if state == expected:
                        continue
                    cases = dict(results[program])
                    if state:
                        cases[test] = state
                    else:
                        del cases[test]
                    self.assertTrue(scope.check(SCRIPTS.parent, {**results, program: cases}, named, {}))
        for test in scope.KEYCHAIN:
            cases = {**results[scope.SECRETS], test: "pass"}
            self.assertTrue(scope.check(SCRIPTS.parent, {**results, scope.SECRETS: cases}, named, {}))
        self.assertTrue(scope.check(SCRIPTS.parent, results, named, {scope.RETIREMENT + ("*",): ()}))
        with tempfile.TemporaryDirectory() as temp:
            self.assertTrue(scope.check(temp, results, named, {}))

        # Exercise the adjudicator separately from the source checks. The
        # split profile must still reject the ignored load, as must the
        # guest if a new exact requirement claims it.
        with patch.object(named_evidence, "named", return_value=(dict.fromkeys(results), named, {})), \
                patch.object(named_evidence, "named_libs", return_value={}), \
                patch.object(named_evidence, "must_run", return_value=[]), \
                patch.object(named_evidence, "required_by_name", return_value=[]):
            def judge(guest, exact=()):
                return named_evidence.judge(SCRIPTS.parent, results, {}, exact=exact, final=True, single_guest=guest)
            self.assertTrue(judge(False)[1])
            lines, failures, count, _ = judge(True)
            self.assertEqual(failures, [])
            self.assertEqual(count, 2)
            self.assertTrue(any(line.startswith("NOT RUN ON LINUX") and scope.LOAD in line for line in lines))
            self.assertTrue(judge(True, [("new claim", scope.RETIREMENT[1], scope.LOAD)])[1])

    def test_inventory_matches_default_and_partial_runs_are_refused(self):
        def invoke(script, *args):
            return subprocess.run([sys.executable, str(SCRIPTS / script), *args], capture_output=True, text=True,
                                  env={k: v for k, v in os.environ.items() if k != "CONNECT_TEST_RECORDS_SILENCE"})

        default = invoke("run-named-evidence.py", "--list")
        local = invoke("run-named-evidence.py", "--list", "--single-guest")
        self.assertEqual(local.returncode, 0, local.stderr)
        self.assertIn("cargo test ", default.stdout)
        self.assertIn("--test " + scope.RETIREMENT[1] + " ", local.stdout)
        self.assertEqual(default.stdout, local.stdout)
        for option, value in [("--place", "guest"), ("--only", "connect-server--lib"), ("--threads", "2")]:
            self.assertEqual(invoke("run-named-evidence.py", "--list", "--single-guest", option, value).returncode, 2)
        self.assertEqual(invoke("check-named-evidence-ran.py", "--single-guest", "--final",
                                "--results", "A", "--results", "B").returncode, 2)
