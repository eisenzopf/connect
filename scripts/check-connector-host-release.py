#!/usr/bin/env python3
"""Build the connector host example as a contributor builds theirs and check what is in it.

The package examples/connector-host is built in release from its own manifest and lock file,
offline. The program must hold no function that exists only for tests: no symbol whose name
has `_for_test`, `test_support` or `fault_injection` in it. `--binary` judges a program that is
already built and builds nothing.
"""
import argparse
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

TOP = Path(__file__).resolve().parent.parent
MANIFEST = "examples/connector-host/Cargo.toml"
BUILD = ["cargo", "build", "--release", "--locked", "--offline", "--manifest-path", MANIFEST]
PACKAGE = TOP / "examples/connector-host"
TEST_ONLY = re.compile(r"_for_test|test_support|fault_injection")


def test_only_names(symbols):
    """The symbol names of `nm` output that only a test build may hold."""
    names = (line.split()[-1] for line in symbols.splitlines() if line.strip())
    return sorted({name for name in names if TEST_ONLY.search(name)})


def built_program(environment):
    """Where cargo puts the program: under CARGO_TARGET_DIR if that is set, else in the package."""
    target = environment.get("CARGO_TARGET_DIR")
    folder = (TOP / target) if target else PACKAGE / "target"
    return folder / "release" / "connect-connector-host"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, help="judge this program and build nothing")
    asked = parser.parse_args()
    program = asked.binary or built_program(os.environ)
    if not asked.binary:
        print(" ".join(BUILD), flush=True)
        if subprocess.run(BUILD, cwd=TOP).returncode != 0:
            print("connector host release: the build failed")
            return 1
    if not program.is_file():
        print(f"connector host release: {program} is missing")
        return 1
    if shutil.which("nm") is None:
        print("connector host release: `nm` is needed to read the program's symbols")
        return 1
    listed = subprocess.run(["nm", str(program)], capture_output=True, text=True)
    count = len(listed.stdout.splitlines())
    if listed.returncode != 0 or count == 0:
        print("connector host release: the program has no readable symbols, so nothing was checked")
        return 1
    found = test_only_names(listed.stdout)
    for name in found[:20]:
        print(name)
    print(f"connector host release: {count} symbols, {len(found)} test-only names"
          + ("" if found else "; the program holds no test feature"))
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
