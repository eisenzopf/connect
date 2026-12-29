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
from lib import named_evidence, single_guest

spec = importlib.util.spec_from_file_location("runner", SCRIPTS / "run-named-evidence.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
COMMIT, TREE = "1" * 40, "2" * 40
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
            with self.assertRaises(SystemExit):
                single_guest.start(root)
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES)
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
            single_guest.finish(root, run, files, False)
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES)
            single_guest.finish(root, run, files, True)
            assigned = single_guest.verify(root, PLACES)
            problems = []
            read = named_evidence.read_results([folder], COMMIT, TREE, None, problems, with_logs=True, assigned=assigned)
            self.assertEqual(problems, [])
            self.assertEqual(set(read), set(PLACES))
            self.assertFalse(named_evidence.read_results([folder], COMMIT, TREE, None, [], with_logs=True, assigned=PLACES))
            path = root / "sample--a.tsv"
            original = path.read_text()
            path.write_text(original.replace("cargo test", "cargo test changed"))
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES)
            for old, new in [(run, "f" * 32), ("Linux", "Darwin"), ("aarch64", "x86_64"),
                             ("single-guest", "guest"), (single_guest.stamp(run), "place guest arch aarch64")]:
                path.write_text(original.replace(old, new))
                files[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
                single_guest.finish(root, run, files, True)
                with self.assertRaises(SystemExit):
                    single_guest.verify(root, PLACES)
            path.unlink()
            with self.assertRaises(SystemExit):
                single_guest.verify(root, PLACES)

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
