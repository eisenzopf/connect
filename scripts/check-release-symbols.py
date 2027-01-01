#!/usr/bin/env python3
"""Check that a release server program holds no function that exists only for tests.

Reads the program's symbols with `nm`. Two kinds of names are refused: any name with `_for_test`,
`test_support` or `fault_injection` in it, and anything in a module of ours that the sources compile
only for a test feature (read from the sources, so a new one needs no entry here). The program must
hold a function of every crate in NEEDED: a stripped or a wrong program proves nothing.

An inlined function leaves no symbol. This does not replace the check of the build's features.
"""
import argparse
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
NAMES = re.compile(r"_for_test|test_support|fault_injection")
NEEDED = ("connect_server", "connect_service", "connect_store", "connect_durable")
MODULE = re.compile(r"((?:^[ \t]*#\[[^\n]*\]\n)*)^[ \t]*(?:pub(?:\([^)]*\))? )?mod (\w+)\s*[;{]", re.M)
FEATURE = r'feature = "(?:test-support|fault-injection)"'
GATE = re.compile(rf"#\[cfg\((?:{FEATURE}|(?:any|all)\((?:(?:test|{FEATURE})(?:, )?)+\))\)\]")
UNIT = "#[cfg(test)]"  # Cargo never builds these into a program.


def test_modules(crates):
    """Modules that only a test build holds, and those whose name a production module has too."""
    gated, plain = set(), set()
    for source in crates.glob("*/src/**/*.rs"):
        for attributes, name in MODULE.findall(source.read_text()):
            if UNIT not in attributes:
                (gated if GATE.search(attributes) else plain).add(name)
    return gated - plain, gated & plain


def part(name):
    """The name as one part of a path, as both of Rust's schemes write it into a symbol."""
    return rf"(?<!\d){len(name)}_?{re.escape(name)}"


def judge(listing, modules):
    """The test-only names in the output of `nm`."""
    names = {line.split()[-1] for line in listing.splitlines() if line.strip()}

    def holding(word, before=""):
        path = re.compile(before + part(word))
        return {name for name in names if word in name and path.search(name)}

    for crate in NEEDED:
        if not holding(crate):
            raise ValueError("No function of " + crate + " is readable: stripped, or another program")
    found = {name for name in names if NAMES.search(name)}
    # The module follows its crate with nothing but other modules between them.
    return sorted(found.union(*(holding(module, r"connect_[a-z0-9_]*") for module in modules)))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("program", type=Path)
    program = parser.parse_args().program
    listing = subprocess.run(["nm", str(program)], capture_output=True, text=True, check=True).stdout
    modules, shared = test_modules(ROOT / "crates")
    found = judge(listing, modules)
    for name in found[:20]:
        print(name)
    print(f"{program}: {len(listing.splitlines())} symbols, {len(modules)} test modules looked for, "
          f"{len(found)} test-only names.")
    if shared:
        print("Not looked for, a production module has the same name: " + ", ".join(sorted(shared)))
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
