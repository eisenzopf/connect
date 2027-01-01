import importlib.util
import sys
import tomllib
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("check_connector_host_lock", REPO / "scripts/check-connector-host-lock.py")
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


def lock(*packages):
    return {"package": [dict(zip(("name", "version", "source", "checksum"), package)) for package in packages]}


REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"


class ConnectorHostLock(unittest.TestCase):
    def test_the_repository_is_in_step(self):
        self.assertEqual(checker.check(REPO), [])

    def test_a_package_of_the_example_alone_is_no_difference(self):
        root = lock(("serde", "1.0.0", REGISTRY, "aa"))
        host = lock(("serde", "1.0.0", REGISTRY, "aa"), ("connect-connector-host", "0.1.0", None, None))
        self.assertEqual(checker.lock_differences(root, host), [])

    def test_one_of_two_root_versions_is_no_difference(self):
        root = lock(("rand", "0.8.5", REGISTRY, "aa"), ("rand", "0.9.2", REGISTRY, "bb"))
        self.assertEqual(checker.lock_differences(root, lock(("rand", "0.9.2", REGISTRY, "bb"))), [])

    def test_another_version_fails(self):
        root = lock(("serde", "1.0.0", REGISTRY, "aa"))
        found = checker.lock_differences(root, lock(("serde", "1.0.1", REGISTRY, "aa")))
        self.assertEqual(len(found), 1)
        self.assertIn("serde 1.0.1", found[0])

    def test_another_checksum_fails(self):
        root = lock(("serde", "1.0.0", REGISTRY, "aa"))
        self.assertEqual(len(checker.lock_differences(root, lock(("serde", "1.0.0", REGISTRY, "ab")))), 1)

    def test_another_source_fails(self):
        root = lock(("quinn-proto", "0.11.0", None, None))
        self.assertEqual(len(checker.lock_differences(root, lock(("quinn-proto", "0.11.0", REGISTRY, "aa")))), 1)

    def test_patch_sources(self):
        root = tomllib.loads('[patch.crates-io]\nrtc-dtls = { path = ".deps/rtc-dtls" }\nquinn-proto = { path = ".deps/quinn-proto" }\n')
        same = tomllib.loads('[patch.crates-io]\nrtc-dtls = { path = "../../.deps/rtc-dtls" }\nquinn-proto = { path = "../../.deps/quinn-proto" }\n')
        missing = tomllib.loads('[patch.crates-io]\nrtc-dtls = { path = "../../.deps/rtc-dtls" }\n')
        elsewhere = tomllib.loads('[patch.crates-io]\nrtc-dtls = { path = "../../.deps/other" }\nquinn-proto = { path = "../../.deps/quinn-proto" }\n')
        extra = tomllib.loads('[patch.crates-io]\nrtc-dtls = { path = "../../.deps/rtc-dtls" }\nquinn-proto = { path = "../../.deps/quinn-proto" }\nring = { path = "../../.deps/ring" }\n')
        self.assertEqual(checker.patch_differences(root, same, REPO), [])
        for other in (missing, elsewhere, extra):
            self.assertEqual(len(checker.patch_differences(root, other, REPO)), 1)


if __name__ == "__main__":
    unittest.main()
