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


def captured_rows(selector):
    if selector == "ten_thousand_accept_finish_pairs":
        return (["slow_ack queued_at_ms=61.3 latency_ms=4.5 group=256"] * 12
                + ["group_detail acks=20000 over_20ms=0 over_50ms=0 over_100ms=0 steady_after_50ms_acks=12736 "
                   "steady_p50_us=3954 steady_p99_us=4318 mean_group_seen_by_job=254.0",
                   "wall_time pairs=10000 sequential_ms=3083 sequential_ack_p50_us=119 sequential_ack_p99_us=395 "
                   "group512_ms=152 widest_group=256 group_ack_p50_us=3873 group_ack_p99_us=4344"])
    rows = []
    for n in [1, 2, 16, 256]:
        if selector == "pages_per_fact_through_the_v3_writer":
            rows.append(f"writer recipients={n} data_statements/fact=2.00 vm_steps/fact=69.0 pages_written/fact=3.216")
        else:
            for layout in ["v2_recipient_clustered", "v3_seq_clustered", "v3_inline_small_fanout"]:
                cost = "1.00" if n <= 2 and "inline" in layout else "2.00"
                rows.append(f"layout recipients={n} {layout} statements/fact={cost} vm_steps/fact=61.0 "
                            "pages_written/fact=2.169 stored_pages/fact=0.017 catchup_statements/recipient=1.00 "
                            "catchup_vm_steps/recipient=71.8 catchup_rows/recipient=5.2 catchup_us/recipient=4.0")
    if selector == "pages_per_fact_through_the_v3_writer":
        rows.append("writer accept+finish pages_written/pair=10.913")
    return rows


def cargo_output(program, names):
    lines = [f"# connect-durable--{program} commit {COMMIT} tree {TREE} time limit 3600 s run {RUN}",
             "    Finished `release` profile [optimized] target(s) in 0.07s",
             f"     Running tests/{program}.rs (target/release/deps/{program})",
             "warning: `--logfile` is deprecated", "running 1 test" if len(names) == 1 else "running 2 tests"]
    lines.extend(f"test {name} ... ok" for name in names)
    lines.append("successes:")
    for name in names:
        lines.extend([f"---- {name} stdout ----", *captured_rows(name)])
    lines.extend(["successes:", *names,
                  f"test result: ok. {len(names)} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.19s",
                  "# cargo exit 0"])
    return "\n".join(lines) + "\n"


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
                selectors = sorted(tests)
                output = cargo_output(key[1], selectors)
                original = "".join(f"ok {test}\n" for test in selectors)

                def write(text=output, invocation=command, names=selectors, state="pass", verdicts=None):
                    report.write_text(text)
                    verdict = "ok" if state == "pass" else state
                    raw = (verdicts if verdicts is not None else "".join(f"{verdict} {test}\n" for test in names)).encode()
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
                                output.replace("... ok", "... FAILED"), output.replace("0 failed", "1 failed"),
                                output.replace("`release`", "`test`"), output + "# cargo exit 0\n"):
                    write(text=changed)
                    self.assertFalse(accepted())
                for selector in selectors:
                    for extra in (f"ok {selector}\n", f"failed {selector}\n", "ok extra\n"):
                        write(verdicts=original + extra)
                        self.assertFalse(accepted())
                    for row in captured_rows(selector):
                        for replacement in ("", row + "\n" + row, row.rsplit(" ", 1)[0]):
                            write(text=output.replace(row + "\n", replacement + "\n", 1))
                            self.assertFalse(accepted(), row)
                if key[1] == "wall_time":
                    write(text=output.replace(" group512_ms=152", ""))
                    self.assertFalse(accepted())
                else:
                    write(text=output.replace("recipients=256", "recipients=16"))
                    self.assertFalse(accepted())
                write(names={"different"})
                self.assertFalse(accepted())
                write(state="ignored")
                self.assertFalse(accepted())
