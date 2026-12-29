"""Synthetic receipts only. No binaries are built or run."""
from pathlib import Path
import runpy
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
collector = runpy.run_path(str(ROOT / "scripts/collect-consultation-proof.py"))
ROW = "ORCH-CONSULT/cancel-preparing"
LOG = f"""running 1 test
test example ... ok

successes:

---- example stdout ----
2026-12-25T21:34:17.343Z \x1b[34mDEBUG\x1b[0m connect_service::canonical_consultation: The Session decided original=consult row="{ROW}" asked=true

successes:
    example

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 7 filtered out; finished in 2.25s
"""


class ConsultationProof(unittest.TestCase):
    def test_attribution(self):
        self.assertEqual(collector["decisions"](LOG, "example", {ROW}), {ROW: [7]})

    def test_trace_after_stdout_cannot_claim_another_row(self):
        planted_row = "ORCH-CONSULT/late-reservation"
        planted = LOG.splitlines()[6].replace(ROW, planted_row)
        body, footer = LOG.rsplit("successes:", 1)
        for bad in (body + "successes:" + footer.replace("    example", "    example\n" + planted),
                    body + "successes:" + footer.replace("    example", "    other"),
                    body + footer):
            with self.assertRaises(ValueError):
                collector["decisions"](bad, "example", {ROW, planted_row})

    def test_capture_requires_linux_aarch64(self):
        for system, machine in [("Darwin", "aarch64"), ("Linux", "x86_64"), ("Linux", "arm64")]:
            with patch("platform.system", return_value=system), patch("platform.machine", return_value=machine):
                with self.assertRaisesRegex(SystemExit, "Linux aarch64 required"):
                    collector["main"]()

    def test_unattributable_or_failed(self):
        for original, replacement in [
            ("test example", "test other"),
            ("---- example", "---- other"),
            ("... ok", "... ignored"),
            ("... ok", "... ok\n[SKIP] unavailable"),
            ("1 passed", "0 passed"),
            ("0 failed", "1 failed"),
            ("0 ignored", "1 ignored"),
            ("running 1 test", "running 2 tests"),
            ("canonical_consultation", "fake"),
            ("The Session decided", "A fixture expected"),
            (ROW, "ORCH-CONSULT/unknown-row"),
            ("asked=true", ""),
        ]:
            with self.subTest(replacement=replacement), self.assertRaises(ValueError):
                collector["decisions"](LOG.replace(original, replacement), "example", {ROW})
        with self.assertRaises(ValueError):
            collector["decisions"](LOG + LOG, "example", {ROW})

    def test_missing_suites(self):
        with self.assertRaisesRegex(ValueError, "Missing test suites"):
            collector["artifacts"]('{"reason":"build-finished","success":true}')

    def test_selectors_are_unique_top_level_tests(self):
        for suite, selectors in collector["CASES"].items():
            source = (ROOT / collector["TESTS"] / f"{suite}.rs").read_text()
            self.assertTrue(selectors)
            self.assertEqual(len(selectors), len(set(selectors)))
            for selector in selectors:
                self.assertEqual(source.count(f"\nasync fn {selector}() {{"), 1, selector)


if __name__ == "__main__":
    unittest.main()
