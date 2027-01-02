import importlib.util
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("check_connector_host_release", REPO / "scripts/check-connector-host-release.py")
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


class ConnectorHostRelease(unittest.TestCase):
    def test_a_program_without_test_code_has_no_test_only_names(self):
        symbols = ("0000000000a1 T _ZN14connect_server3cli5serve15serve_canonical17h0123456789abcdefE\n"
                   "                 U memcpy\n"
                   "0000000000b2 t _ZN13connect_store5Store7execute17h0123456789abcdefE\n")
        self.assertEqual(checker.test_only_names(symbols), [])

    def test_each_kind_of_test_only_name_is_found(self):
        for name in ("_ZN13connect_store5Store17occupied_for_test17habcE",
                     "_ZN15connect_service12test_support5start17habcE",
                     "_ZN15connect_service15fault_injection4trip17habcE"):
            self.assertEqual(checker.test_only_names(f"0000000000a1 t {name}\n"), [name])

    def test_the_build_is_the_contributors_own(self):
        self.assertEqual(checker.BUILD, ["cargo", "build", "--release", "--locked", "--offline",
                                         "--manifest-path", "examples/connector-host/Cargo.toml"])

    def test_the_program_is_looked_for_where_cargo_puts_it(self):
        own = checker.built_program({})
        self.assertEqual(own, checker.PACKAGE / "target/release/connect-connector-host")
        elsewhere = checker.built_program({"CARGO_TARGET_DIR": "/somewhere/else"})
        self.assertEqual(str(elsewhere), "/somewhere/else/release/connect-connector-host")
        relative = checker.built_program({"CARGO_TARGET_DIR": "out"})
        self.assertEqual(relative, checker.TOP / "out/release/connect-connector-host")


if __name__ == "__main__":
    unittest.main()
