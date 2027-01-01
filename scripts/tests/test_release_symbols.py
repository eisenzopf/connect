"""The release server program holds no function that exists only for tests."""
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[2]
checker = runpy.run_path(str(ROOT / "scripts/check-release-symbols.py"))
judge = checker["judge"]
CLEAN = "".join(f"0000a1 T _ZN{len(name)}{name}3run17h0123456789abcdefE\n" for name in checker["NEEDED"])


class ReleaseSymbols(unittest.TestCase):
    def test_a_clean_program_passes(self):
        self.assertEqual(judge(CLEAN + "                 U memcpy\n", {"statement_probe"}), [])

    def test_each_kind_of_test_only_name_is_found(self):
        for name in ("_ZN13connect_store5Store17occupied_for_test17habcE",
                     "_ZN15connect_service12test_support5start17habcE",
                     "_ZN15connect_service15fault_injection4trip17habcE",
                     "_ZN15connect_durable15statement_probe5start17habcE",
                     "_RNvNtCs1_15connect_durable15statement_probe5start"):
            self.assertEqual(judge(CLEAN + "0000a1 t " + name + "\n", {"statement_probe"}), [name])

    def test_another_librarys_module_is_not_ours(self):
        self.assertEqual(judge(CLEAN + "0000a1 t _ZN5tokio5fault3run17habcE\n"
                               "0000a1 t _RINvNt4core7inspectNtCs1_15connect_service6Server\n", {"fault", "inspect"}), [])

    def test_a_stripped_or_another_program_proves_nothing(self):
        for listing in ("", CLEAN.split("\n", 1)[1]):
            with self.assertRaisesRegex(ValueError, "stripped, or another program"):
                judge(listing, set())

    def test_the_sources_name_the_test_modules(self):
        with TemporaryDirectory() as directory:
            source = Path(directory) / "one/src/lib.rs"
            source.parent.mkdir(parents=True)
            source.write_text('#[cfg(feature = "test-support")]\npub mod probe;\n'
                              '#[cfg(any(test, feature = "fault-injection"))]\n#[path = "x.rs"]\nmod both {\n}\n'
                              '#[cfg(feature = "cli")]\nmod cli;\nmod shared;\n#[cfg(feature = "test-support")]\nmod shared;\n'
                              '#[cfg(test)]\nmod unit;\n')
            self.assertEqual(checker["test_modules"](Path(directory)), ({"probe", "both"}, {"shared"}))
        found = checker["test_modules"](ROOT / "crates")[0]
        self.assertLessEqual({"statement_probe", "switch_faults", "fault"}, found)


if __name__ == "__main__":
    unittest.main()
