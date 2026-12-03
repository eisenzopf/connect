"""Collect the ordinary Store membership case names as reported by Cargo."""

import re
from pathlib import Path


def membership_test_names(root: Path) -> set[str]:
    store = root / "crates/connect-store"
    suites = (
        (store / "tests/gate6_membership.rs", ""),
        (store / "src/membership/guarded_fixture_tests.rs", "membership::guarded_fixture_tests::"),
    )
    return {
        prefix + name
        for path, prefix in suites
        for name in re.findall(r"^#\[test\]\s+fn (\w+)\(", path.read_text(), re.MULTILINE)
    }
