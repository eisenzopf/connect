"""Synthetic libtest and process controls. No product workloads."""

import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from lib.replacement_cost import COST, PHASES
from lib.replacement_checks import (MEASURE, MUTANT_PREFIX, NATIVE, RUNTIME,
                                    check_results, listing, preflight, schedule)

spec = importlib.util.spec_from_file_location("runner", SCRIPTS / "verify-replacement-switch.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)

CASES = ["public::leave", "public::restart"]
GOOD = """
running 2 tests
test public::leave ... ok
test public::restart ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.56s
"""


class Selection(unittest.TestCase):
    def test_frozen_coverage(self):
        plan, children = schedule()
        self.assertEqual({name: len(cases) for name, cases in plan.items()}, {
            "behaviour_connection_replace": 14, "runtime_replace_cost": 1, "behaviour_replace_mac": 3,
            "behaviour_sip": 14, "behaviour_telephone": 17, RUNTIME: 158,
            "gate6_canonical_webtransport": 10, "gate6_replacement_video": 13,
        })
        self.assertEqual(plan["runtime_replace_cost"], [COST])
        self.assertIn("connection_replace::replacement_candidate::"
                      "a_pending_candidate_is_retired_once_then_activated_under_its_public_id",
                      plan["behaviour_connection_replace"])
        for target, cases in plan.items():
            available = set(cases) | (children if target == RUNTIME else set())
            preflight(target, cases, available, available & (children | {MEASURE}), children)
            if target in MUTANT_PREFIX:
                self.assertEqual(sum("::e_e_mutants::" in n for n in cases), 10)
        for name in (
            "activation::production_captured_replacement_revocation_never_publishes_ready_or_replays_movement",
            "activation::crash::production_sigkill_captured_replacement_recovers_stopped_without_ready_or_replay",
            "av::production_replacement_av_retains_resources_and_opens_video_only_after_known_audio_commit",
            "managed_real_post_begin_sql_failure_is_not_retried_or_relabelled_not_submitted",
        ):
            self.assertIn(NATIVE + name, plan[RUNTIME])

    def test_listing_does_not_collapse_duplicates_or_incomplete_rows(self):
        self.assertEqual(listing("0 tests, 0 benchmarks\n"), set())
        self.assertEqual(listing("a: test\n\n1 test, 0 benchmarks"), {"a"})
        for wrong in ("a: test", "a: test\na: test\n2 tests, 0 benchmarks",
                      "a: test\n2 tests, 0 benchmarks", "a: failed\n1 test, 0 benchmarks"):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                listing(wrong)

    def test_missing_unknown_ignored_and_unrecognized_child_are_blocking(self):
        for available, ignored in ((set(CASES[:1]), set()), (set(CASES + ["unknown"]), set()),
                                   (set(CASES), set(CASES[:1])), (set(CASES), {"absent"})):
            with self.subTest(available=available, ignored=ignored), self.assertRaises(ValueError):
                preflight("behaviour_connection_replace", CASES, available, ignored, set())
        plan, children = schedule()
        for unexpected in (NATIVE + "extra", MUTANT_PREFIX[RUNTIME] + "replace_strict::e_e_mutants::new"):
            with self.assertRaises(ValueError):
                preflight(RUNTIME, plan[RUNTIME], set(plan[RUNTIME]) | children | {unexpected},
                          children | {unexpected}, children)

    def test_all_results_and_exit_code_required(self):
        check_results(GOOD, CASES, set(CASES), 0)
        for bad in (GOOD + GOOD, GOOD.replace("2 tests", "1 test"),
                    GOOD.replace("::leave", "::different"), GOOD.replace("::leave", "::restart"),
                    GOOD.replace("test public::restart ... ok", ""),
                    GOOD.replace(" ... ok", " ... FAILED"), GOOD.replace(" ... ok", " ... ignored"),
                    GOOD.replace("2 passed", "1 passed"), GOOD.replace("0 failed", "1 failed"),
                    GOOD.replace("0 ignored", "1 ignored"), GOOD.replace("0 measured", "1 measured"),
                    GOOD.replace("0 filtered", "1 filtered"), GOOD.replace("finished", "aborted"),
                    GOOD + "SKIPPED: requires CONNECT_TELEPHONY_PATH=runtime\n"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check_results(bad, CASES, set(CASES), 0)
        with self.assertRaises(ValueError):
            check_results(GOOD, CASES, set(CASES), 101)

    def test_only_unrelated_tests_may_be_filtered(self):
        available = set(CASES + ["other"])
        check_results(GOOD.replace("0 filtered", "1 filtered"), CASES, available, 0)
        with self.assertRaises(ValueError):
            check_results(GOOD, CASES, available, 0)

    def test_measurement_requires_a_runtime_sample(self):
        selected = [MEASURE, CASES[1]]
        report = GOOD.replace(CASES[0], MEASURE)
        good = ("MEASURE path=runtime store_statements_setup=5 store_dml_setup=1 "
                "store_vm_steps_setup=100 durable_statements_setup=5 "
                "durable_vm_steps_setup=130 release_ms=100.3")
        self.assertEqual(check_results(report + good, selected, set(selected), 0), good)
        for sample in ("", good.replace("runtime", "old"), good + "\n" + good,
                       good.replace("durable_vm_steps_setup=130", "durable_vm_steps_setup=0")):
            with self.assertRaises(ValueError):
                check_results(report + sample, selected, set(selected), 0)

    def test_cost_report_needs_the_exact_phases_trace_and_audio(self):
        phases = "".join(
            f"replace phase={phase} cumulative Store=SqlCounts {{ statements: {n}, select: {n}, "
            "with_cte: 0, dml: 0, transaction: 0, pragma: 0, other: 0, nested: 0 } "
            "durable=Counts { statements: 4, triggers: 1, bodies: 2, commits: 3, controls: 3, reads: 1, writes: 2, journal_writes: 1 } "
            f"store_triggers=0 store_vm_progress={10*n} durable_vm_progress=200 elapsed_us={50000*n}\n"
            for n, phase in enumerate(PHASES, 1)
        )
        total = ("replace executed=14 heard=11 max_gap=100ms vm_progress=280 "
                 "reply_us=350000 elapsed_us=400000 Store shapes={}")
        report = (f"running 1 test\ntest {COST} ... ok\n{phases}{total}\n"
                  "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1s\n")
        sample = check_results(report, [COST], {COST}, 0)
        self.assertEqual(sample["executed"], 14)
        self.assertEqual(sample["durable_bodies"], 2)
        self.assertEqual(sample["vm_progress"], 280)
        self.assertEqual(sample["journal_writes"], 1)
        self.assertEqual(sample["reply_us"], 350000)
        self.assertEqual(sample["elapsed_us"], 400000)
        for bad in (report.replace(phases, ""), report + total, report.replace(total, ""),
                    report.replace("phase=ready", "phase=media"), report.replace("commits: 3", "commits: 0"),
                    report.replace("dml: 0", "dml: 1"), report.replace("other: 0", "other: 1"),
                    report.replace("statements: 8", "statements: 2"), report.replace("100ms", "101ms"),
                    report.replace("heard=11", "heard=9"), report.replace("executed=14", "executed=13"),
                    report.replace("executed=14", "executed=15"), report.replace("executed=14", "executed=100"),
                    report.replace("store_triggers=0", "store_triggers=1"),
                    report.replace("nested: 0", "nested: 1"),
                    report.replace("journal_writes: 1", "journal_writes: 0"),
                    report.replace("journal_writes: 1", "journal_writes: 3"),
                    report.replace("reads: 1", "reads: 2"),
                    report.replace("store_vm_progress=80", "store_vm_progress=0"),
                    report.replace("durable_vm_progress=200", "durable_vm_progress=0"),
                    report.replace("vm_progress=280", "vm_progress=281"),
                    report.replace("reply_us=350000", "reply_us=400000"),
                    report.replace("elapsed_us=400000", "elapsed_us=1"),
                    report.replace("elapsed_us=400000", "")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check_results(bad, [COST], {COST}, 0)

    def test_subprocess_exit_is_the_original_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            record = {}
            for code in (0, 101):
                with self.subTest(code=code):
                    name = f"exit{code}"
                    args = ["-c", f"print({GOOD!r}); raise SystemExit({code})"]
                    if code:
                        with self.assertRaises(ValueError):
                            runner.invoke(Path(tmp), record, name, Path(sys.executable), args, 10)
                    else:
                        output = runner.invoke(Path(tmp), record, name, Path(sys.executable), args, 10)
                        check_results(output, CASES, set(CASES), record[name]["exit_code"])
                    self.assertEqual(record[name]["exit_code"], code)
                    self.assertTrue(record[name]["original_supervisor_joined"])

    def test_changed_source_or_failed_build_cannot_issue_a_clean_receipt(self):
        for change in (True, False):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as tmp:
                with (patch.object(runner, "ROOT", Path(tmp)), patch.object(sys, "argv", ["runner"]),
                      patch.object(runner.platform, "system", return_value="Darwin"),
                      patch.object(runner.platform, "machine", return_value="arm64"),
                      patch.object(runner, "command"),
                      patch.object(runner, "source", side_effect=["v1", "v2"] if change else None,
                                   return_value="v1"),
                      patch.object(runner, "suite", side_effect=None if change else ValueError("build failed")),
                      patch("builtins.print")):
                    self.assertEqual(runner.main(), 1)
                receipt = json.loads(next(Path(tmp).rglob("receipt.json")).read_text())
                self.assertFalse(receipt.get("complete"))
                if change:
                    self.assertTrue(receipt["unrun"])
                else:
                    self.assertEqual(set(receipt["results"]), set(schedule()[0]))
                    self.assertTrue(all("error" in e for e in receipt["results"].values()))


if __name__ == "__main__":
    unittest.main()
