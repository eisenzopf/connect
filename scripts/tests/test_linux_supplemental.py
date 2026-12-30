"""Keep historical coverage and Linux rerun results distinct."""
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch

SCRIPTS = Path(__file__).resolve().parents[1]
with patch.object(sys, "path", [str(SCRIPTS), *sys.path]):
    PROOF = runpy.run_path(str(SCRIPTS / "check-linux-supplemental.py"))


class SupplementalTests(unittest.TestCase):
    def test_one_program_and_selector_for_each_original_case(self):
        records = PROOF["groups"]()
        selected = [(binary, name) for lane in PROOF["LOGS"]
                    for binary, names, _ in PROOF["commands"](records, lane) for name in names]
        self.assertEqual(len(selected), 108)
        self.assertEqual(len(set(selected)), len(selected))
        self.assertCountEqual(selected, [(case["binary"], case["symbol"])
                                        for row in records.values() for case in row["checks"]])

    def test_digest_match_alone_cannot_replace_the_right_test_and_release_build(self):
        program = "cargo test --release --test pages -- --exact a"
        expected = [("pages", ["a"], program)]
        data = ("source\ntree\nLinux aarch64\n" + program + "\n"
                " Running tests/pages.rs (/build/release/deps/pages-0123456789abcdef)\n"
                "test a ... ok\n"
                "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured\nEXIT 0\n")
        check = PROOF["check_run"]
        check(data, "source", "tree", expected)
        for key, changed in (("Linux aarch64", "Darwin arm64"), ("tree", "other"), ("source", ""),
                             ("--exact a", "a"), ("test a", "test b"), ("... ok", "... ignored"),
                             ("0 failed", "1 failed"), ("0 ignored", "1 ignored"),
                             ("/release/", "/debug/"), ("pages.rs", "other.rs"), ("EXIT 0", "")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                check(data.replace(key, changed), "source", "tree", expected)
        for extra in ("EXIT 1", "Darwin arm64", "a" * 40, "test result: FAILED"):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                check(data.replace(program, extra + "\n" + program), "source", "tree", expected)
        with self.assertRaises(ValueError):
            check(data.replace(" Running", "test result: FAILED\n Running"), "source", "tree", expected)
        with self.assertRaises(ValueError):
            check(data.replace(" Running", " Running fake\n Running"), "source", "tree", expected)
        with self.assertRaises(ValueError):
            check(data + data, "source", "tree", expected)
