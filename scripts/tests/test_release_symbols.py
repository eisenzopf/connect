"""The release server program holds no function that exists only for tests."""
from pathlib import Path
import runpy
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[2]
checker = runpy.run_path(str(ROOT / "scripts/check-release-symbols.py"))
NEEDED = "".join(f"0000a1 T _ZN{len(name)}{name}3run17h0123456789abcdefE|{name}::run\n" for name in checker["NEEDED"])
MODULES = {"connect_durable::statement_probe", "connect_store::session_signal::evidence::inspect"}


def judge(lines, modules=MODULES, needed=NEEDED):
    """The raw names found. A line holds what `nm` writes, then `|` and the name demangled."""
    both = [line.split("|") for line in (needed + lines).splitlines()]
    raw = "\n".join(line[0] for line in both)
    return list(checker["judge"](raw, "\n".join(line[0].rsplit(" ", 1)[0] + " " + line[1] for line in both), modules))


class ReleaseSymbols(unittest.TestCase):
    def test_a_clean_program_passes(self):
        self.assertEqual(judge("                 U memcpy|memcpy\n"), [])

    def test_each_kind_of_test_only_name_is_found(self):
        for raw, name in (
            ("_ZN13connect_store5Store17occupied_for_test17h0E", "connect_store::Store::occupied_for_test"),
            ("_ZN15connect_service12test_support5start17h0E", "connect_service::test_support::start"),
            ("_ZN15connect_service15fault_injection4trip17h0E", "connect_service::fault_injection::trip"),
            ("_ZN15connect_durable15statement_probe5start17h0E", "connect_durable::statement_probe::start"),
            ("_RNvNtCs1_15connect_durable15statement_probe5start", "connect_durable::statement_probe::start"),
            ("_RNvNtCs1_15connect_durable15statement_probe5start", "connect_durable[9e76ffa45e0c11]::statement_probe::start"),
            # A test function that is only an argument of somebody else's.
            ("_RINvNtCs4_4core3ptr4dropNtNtB4_15statement_probe4GateE", "core::ptr::drop::<connect_durable::statement_probe::Gate>"),
            # A method that the module adds to a type of its parent. Its readable name does not show the module.
            ("_RNvMs_NtNtNtCs1_13connect_store14session_signal8evidence7inspectNtB8_5Store4look", "<connect_store::Store>::look"),
        ):
            self.assertEqual(judge(f"0000a1 t {raw}|{name}\n"), [raw])

    def test_an_ordinary_function_named_like_a_test_module_passes(self):
        self.assertEqual(judge(
            "0000a1 t _RNvNtCs1_13connect_store8recovery7inspect|connect_store::recovery::inspect\n"
            "0000a1 t _RNCNvNtCs1_13connect_store8recovery7inspect0B5_|connect_store::recovery::inspect::{closure#0}\n"
            "0000a1 t _RNvNtCs1_13connect_store11transitions15statement_probe|connect_store::transitions::statement_probe\n"
            # In the same parent, and still a function.
            "0000a1 t _RNvCs1_15connect_durable15statement_probe|connect_durable::statement_probe\n"), [])

    def test_a_linker_stub_is_judged_as_the_name_it_jumps_to(self):
        def both(raw, name):
            return f"0000a1 t {raw}|{name}\n0000a2 t __{raw}_veneer|__{raw}_veneer\n"

        raw = ("_RINvXs6_NtCs45Z1P9LkCCv_10serde_json5errorNtB6_5ErrorNtNtCsac82B7E315A_10serde_core2de5Error6customBE_"
               "ECscorzv9MPwPo_16connect_protocol")
        name = "<serde_json::error::Error as serde_core::de::Error>::custom::<serde_json::error::Error>"
        self.assertEqual(f"__{raw}_veneer", "___RINvXs6_NtCs45Z1P9LkCCv_10serde_json5errorNtB6_5ErrorNtNtCsac82B7E315A_10"
                         "serde_core2de5Error6customBE_ECscorzv9MPwPo_16connect_protocol_veneer")
        self.assertEqual(judge(both(raw, name)), [])
        for raw, name in (
            ("_RNvNtCs1_15connect_durable15statement_probe5start", "connect_durable::statement_probe::start"),
            # Only the readable form of the name inside tells this one.
            ("_RINvNtCs4_4core3ptr4dropNtNtCs1_15connect_durableB4_E",
             "core::ptr::drop::<connect_durable::statement_probe::Gate>"),
        ):
            self.assertEqual(judge(both(raw, name)), sorted([raw, f"__{raw}_veneer"]))
        # The name inside is not in the program, or is not readable either.
        raw = "_RNvNtCs1_15connect_durable8movement5start"
        for lines in (f"0000a2 t __{raw}_veneer|__{raw}_veneer\n", both(raw, raw)):
            with self.assertRaisesRegex(ValueError, "cannot read the name"):
                judge(lines)

    def test_another_librarys_module_is_not_ours(self):
        self.assertEqual(judge(
            "0000a1 t _ZN5tokio15statement_probe3run17h0E|tokio::statement_probe::run\n"
            "0000a1 t _RINvNt4core7inspectNtCs1_15connect_service6Server|core::inspect::<connect_service::Server>\n"), [])

    def test_a_stripped_or_another_program_proves_nothing(self):
        for needed in ("", NEEDED.split("\n", 1)[1]):
            with self.assertRaisesRegex(ValueError, "stripped, or another program"):
                judge("", needed=needed)
        with self.assertRaisesRegex(ValueError, "name no test module"):
            judge("", set())
        raw = "_RNvNtCs1_15connect_durable15statement_probe5start"
        with self.assertRaisesRegex(ValueError, "cannot read the name"):
            judge(f"0000a1 t {raw}|{raw}\n")

    def test_the_sources_name_the_test_modules(self):
        gate = '#[cfg(feature = "test-support")]\n'
        with TemporaryDirectory() as directory:
            crate = Path(directory) / "one"
            for name, text in {
                "Cargo.toml": '[package]\nname = "connect-one"\n[[bin]]\nname = "tool"\npath = "src/main.rs"\n',
                "src/main.rs": gate + "mod probe {\n}\n",
                "src/lib.rs": gate + "pub mod probe;\n"
                '#[cfg(any(test, feature = "fault-injection"))]\n#[path = "x.rs"]\nmod both {\n}\n'
                '#[cfg(feature = "cli")]\nmod cli;\nmod twice {}\n' + gate + "mod twice {}\n"
                "#[cfg(test)]\nmod unit;\nmod inline {\n    " + gate + "    mod gate;\n}\nmod after;\n"
                '#[path = "elsewhere/odd.rs"]\nmod moved;\n',
                "src/cli.rs": "mod deep;\n", "src/cli/deep/mod.rs": gate + "mod fixture;\n",
                "src/after.rs": gate + "pub(crate) mod gate;\n", "src/elsewhere/odd.rs": "mod beside;\n",
                "src/elsewhere/beside.rs": gate + "mod last;\n",
            }.items():
                (crate / name).parent.mkdir(parents=True, exist_ok=True)
                (crate / name).write_text(text)
            self.assertEqual(checker["test_modules"](Path(directory)), ({
                "tool::probe", "connect_one::probe", "connect_one::both", "connect_one::inline::gate",
                "connect_one::after::gate", "connect_one::cli::deep::fixture", "connect_one::moved::beside::last",
            }, {"connect_one::twice"}))
            (crate / "src/after.rs").unlink()
            with self.assertRaisesRegex(ValueError, "connect_one::after is not found"):
                checker["test_modules"](Path(directory))
        found = checker["test_modules"](ROOT / "crates")[0]
        self.assertLessEqual({"connect_durable::statement_probe", "connect_durable::fault",
                              "connect_service::canonical_media::switch_faults",
                              "connect_store::session_signal::evidence::inspect"}, found)


if __name__ == "__main__":
    unittest.main()
