"""Synthetic measurement receipts. No product tests or builds."""
import hashlib
import importlib.util
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib import named_evidence

spec = importlib.util.spec_from_file_location("runner", SCRIPTS / "run-named-evidence.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)
COMMIT, TREE, RUN = "1" * 40, "2" * 40, "3" * 32


class ReleaseMeasurements(unittest.TestCase):
    def test_exact_programs_and_commands(self):
        required = set(named_evidence.must_run(str(SCRIPTS.parent)))
        release = {key for key in required if "--release" in runner.command(*key, 1)}
        self.assertEqual(release, {("connect-durable", "pages"), ("connect-durable", "wall_time")})
        self.assertNotIn(("connect-durable", "op_index"), named_evidence.places(str(SCRIPTS.parent)))
        for key in release:
            command = runner.command(*key, 1)
            self.assertIn("--show-output", command)
            self.assertEqual(command[command.index("--features") + 1], "test-support")
            self.assertEqual(command[-1], "--test-threads=1")
            source = (SCRIPTS.parent / "crates" / key[0] / "tests" / (key[1] + ".rs")).read_text()
            for name in named_evidence.RELEASE_MEASUREMENTS[key]:
                self.assertIn(f"fn {name}()", source)

    def test_final_read_rejects_missing_or_changed_measurements_and_wrong_profile(self):
        for key, tests in named_evidence.RELEASE_MEASUREMENTS.items():
            with self.subTest(key=key), tempfile.TemporaryDirectory() as directory:
                root, name = Path(directory), "--".join(key)
                logs = root / "logs"
                logs.mkdir()
                report = logs / (name + ".log")
                command = " ".join(runner.command(*key, 1))
                rows = ("".join(f"writer recipients={i} data_statements/fact=2.00 vm_steps/fact=69.0 pages_written/fact=3.000\n"
                                for i in (1, 2, 16, 256)) if key[1] == "pages" else
                        "wall_time pairs=10000 sequential_ms=3000 sequential_ack_p99_us=300 group_ack_p99_us=6000\n")
                output = f"# {name} commit {COMMIT} tree {TREE} time limit 3600 s run {RUN}\n{rows}# cargo exit 0\n"

                def write(text=output, invocation=command, names=tests, state="pass"):
                    report.write_text(text)
                    verdict = "ok" if state == "pass" else state
                    raw = "".join(f"{verdict} {test}\n" for test in names).encode()
                    (logs / (name + ".libtest.log")).write_bytes(raw)
                    proof = runner.result_file(*key, COMMIT, TREE, names, dict.fromkeys(names, state), invocation,
                                               hashlib.sha256(raw).hexdigest(), guest_run=RUN,
                                               measurement_digest=hashlib.sha256(text.encode()).hexdigest())
                    (root / (name + ".tsv")).write_text(proof)

                def accepted():
                    problems = []
                    results = named_evidence.read_results([directory], COMMIT, TREE, None, problems, with_logs=True)
                    self.assertEqual(bool(results), not problems)
                    return key in results

                write()
                self.assertTrue(accepted())
                report.unlink()
                self.assertFalse(accepted())
                report.write_text(output + "changed")
                self.assertFalse(accepted())
                for fragment in ("--release ", "--features test-support ", "--show-output "):
                    write(invocation=command.replace(fragment, ""))
                    self.assertFalse(accepted())
                for changed in (output.replace(RUN, "4" * 32), output.replace("exit 0", "exit 1"),
                                output.replace(rows.splitlines()[0], "")):
                    write(text=changed)
                    self.assertFalse(accepted())
                write(names={"different"})
                self.assertFalse(accepted())
                write(state="ignored")
                self.assertFalse(accepted())
