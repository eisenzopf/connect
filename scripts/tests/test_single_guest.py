"""Synthetic named-evidence receipts. No product tests or builds."""
import hashlib
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import guest_dedicated, named_evidence, single_guest

spec = importlib.util.spec_from_file_location("runner", SCRIPTS / "run-named-evidence.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
COMMIT, TREE = "1" * 40, "2" * 40
EXCEPTIONS = named_evidence.read_exceptions(SCRIPTS / "fixtures/named-evidence-exceptions.tsv")
PLACES = {("sample", "a"): "guest", ("sample", "b"): "cloud"}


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
            for path in guest_dedicated.LOGS:
                log = folder / path
                log.parent.mkdir(parents=True)
                lines = [f"# commit {COMMIT} tree {TREE} run {run}"]
                lines += [f"ok {test}" for (_, _, test), row in EXCEPTIONS.items()
                          if row[0] == "ignored-by-design" and row[3] == path]
                log.write_text("\n".join(lines) + "\n")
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
            for path in guest_dedicated.LOGS:
                log = folder / path
                original = log.read_text()
                log.write_text(original + "# substituted\n")
                with self.assertRaisesRegex(SystemExit, "changed guest dedicated"):
                    single_guest.verify(root, PLACES, EXCEPTIONS, COMMIT, TREE)
                for changed in (original.replace(run, "stale"), original.replace(COMMIT, "old"),
                                original.replace("ok ", "failed "), original.splitlines()[0]):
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
            summary = {"scratch": "example", "targets": {"webtransport": {"cases": [
                {"test": "case", "passed": True, "archive_log_sha256": "0" * 64}]}}}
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

    def test_inventory_matches_default_and_partial_runs_are_refused(self):
        def invoke(script, *args):
            return subprocess.run([sys.executable, str(SCRIPTS / script), *args], capture_output=True, text=True,
                                  env={k: v for k, v in os.environ.items() if k != "CONNECT_TEST_RECORDS_SILENCE"})

        default = invoke("run-named-evidence.py", "--list")
        local = invoke("run-named-evidence.py", "--list", "--single-guest")
        self.assertEqual(local.returncode, 0, local.stderr)
        self.assertIn("cargo test ", default.stdout)
        self.assertEqual(default.stdout, local.stdout)
        for option, value in [("--place", "guest"), ("--only", "connect-server--lib"), ("--threads", "2")]:
            self.assertEqual(invoke("run-named-evidence.py", "--list", "--single-guest", option, value).returncode, 2)
        self.assertEqual(invoke("check-named-evidence-ran.py", "--single-guest", "--final",
                                "--results", "A", "--results", "B").returncode, 2)
