#!/usr/bin/env python3
"""Show that two commits are the same product for the 16 Linux configurations.

The configurations may run on C1 while the receipts and pages of C2 are
written. That holds only if C2 differs from C1 in nothing the configurations
build or run:
- the product: crates, contracts, patches, dependencies, orchestration, sdk,
  examples, config, deploy, fuzz, and every file at the top of the repository
  (Cargo files, toolchain file);
- every file outside those folders that a build of the product reads: each
  include!, include_str! and include_bytes! of its Rust, and each path a
  build script spells. They are found by machine in the product's own
  text, not from a list. A folder a build script spells counts with all its
  files. An include that the check cannot resolve fails it;
- the matrix runner and every file under scripts/ that it can reach. A file
  is reached when the runner, or a file reached from it, names it by its file
  name or, for Python, by its module name.
Everything else that differs is listed. The record names both commits and is
kept with the evidence of the run. It does not rewrite the run's own commit.

  check-same-product.py C1 C2 [--record FILE]
"""
import argparse
from functools import lru_cache
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
RUNNER = "scripts/run-gate6-transport-matrix.py"
PRODUCT = ("crates", "contracts", "patches", "dependencies", "orchestration", "sdk", "examples", "config", "deploy", "fuzz")


def git(*args):
    return subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True).stdout


@lru_cache(maxsize=None)
def reached(commit):
    """Every file under scripts/ that the runner can reach at this commit, by name."""
    names = git("ls-tree", "-r", "--name-only", commit, "scripts").decode().splitlines()
    if RUNNER not in names:
        raise ValueError("No matrix runner at " + commit)
    words = {}
    for name in names:
        path = Path(name)
        words.setdefault(path.name, set()).add(name)
        if path.suffix == ".py":
            words.setdefault(path.stem, set()).add(name)
    found, queue = {RUNNER}, [RUNNER]
    while queue:
        text = git("show", f"{commit}:{queue.pop()}").decode(errors="replace")
        for word in set(re.findall(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", text)):
            for name in words.get(word, ()):
                if name not in found:
                    found.add(name)
                    queue.append(name)
    return frozenset(found)


INCLUDE = re.compile(r'include(?:_str|_bytes)?!\(\s*(concat!\(\s*env!\("(\w+)"\)\s*,\s*)?"([^"]*)"')
LITERAL = re.compile(r'"((?:[^"\\]|\\.)*)"')


@lru_cache(maxsize=None)
def read_by_builds(commit):
    """(files, folders) outside the product folders that a build of the product reads.

    Found in the product's own Rust: every include!, include_str! and include_bytes!, resolved from its file
    or from its package, and every path a build script (build.rs, build_support/) spells in a string. A
    folder spelled there counts with all its files. An include this cannot resolve fails the check.
    """
    names = git("ls-tree", "-r", "--name-only", commit).decode().splitlines()
    tracked = set(names)
    folders = {"/".join(name.split("/")[:n]) for name in names for n in range(1, name.count("/") + 1)}
    outside = lambda name: name.split("/")[0] not in PRODUCT and "/" in name
    packages = {str(Path(name).parent) for name in names if name.endswith("Cargo.toml")}
    files, whole = set(), set()
    rust = [name for name in names if name.endswith(".rs") and name.split("/")[0] in PRODUCT]
    using = git("grep", "-l", "-E", "include(_str|_bytes)?!", commit, "--", *PRODUCT).decode().splitlines()
    for listed in using:
        name = listed.split(":", 1)[1]
        if not name.endswith(".rs"):
            continue
        text = git("show", f"{commit}:{name}").decode(errors="replace")
        found = []
        for start in re.finditer(r"include(?:_str|_bytes)?!\(", text):
            line = text[text.rfind("\n", 0, start.start()) + 1:start.start()].lstrip()
            if line.startswith(('"', "//")):
                continue  # a word inside a string or a comment, as in the tests of the layering check
            match = INCLUDE.match(text, start.start())
            if not match:
                raise ValueError("An include that this check cannot read in " + name)
            found.append(match.groups())
        for joined, variable, target in found:
            if variable == "OUT_DIR":
                continue
            if joined:
                if variable != "CARGO_MANIFEST_DIR":
                    raise ValueError("An include from an unknown place in " + name)
                base = max((p for p in packages if name.startswith(p + "/")), key=len)
                target = target.lstrip("/")
            else:
                base = str(Path(name).parent)
            parts = []
            for part in (base + "/" + target).split("/"):
                if part == "..":
                    if not parts:
                        raise ValueError("An include outside the repository in " + name)
                    parts.pop()
                elif part not in ("", "."):
                    parts.append(part)
            path = "/".join(parts)
            if path.startswith(".deps/"):
                continue  # prepared from dependencies/ and patches/, which are product folders
            if path not in tracked:
                raise ValueError(f"Include of a file that is not there: {path} in {name}")
            if outside(path):
                files.add(path)
    for name in rust:
        if Path(name).name != "build.rs" and "/build_support/" not in name:
            continue
        for literal in LITERAL.findall(git("show", f"{commit}:{name}").decode(errors="replace")):
            path = literal.rstrip("/")
            if path in tracked and outside(path):
                files.add(path)
            elif path in folders and outside(path + "/"):
                whole.add(path)
    return frozenset(files), frozenset(whole)


def named(name, words):
    """A build reads the file itself, or a build script spells a folder above it."""
    files, whole = words
    parts = name.split("/")
    return name in files or any("/".join(parts[:n]) in whole for n in range(1, len(parts)))


def compare(first, second):
    first, second = (git("rev-parse", "--verify", commit + "^{commit}").decode().strip() for commit in (first, second))
    changed = [line for line in git("diff", "--name-only", "--no-renames", first, second).decode().splitlines() if line]
    runs = reached(first) | reached(second)  # by full commit id
    one, two = read_by_builds(first), read_by_builds(second)
    words = one[0] | two[0], one[1] | two[1]
    product = [name for name in changed if "/" not in name or name.split("/")[0] in PRODUCT]
    reads = [name for name in changed if name not in product and named(name, words)]
    runner = [name for name in changed if name in runs]
    other = [name for name in changed if name not in product and name not in runner and name not in reads]
    unknown = [name for name in other if name.split("/")[0] not in ("docs", "scripts")]
    return {"format": "connect/same-product/1", "first": first, "second": second,
            "first_tree": git("rev-parse", first + "^{tree}").decode().strip(),
            "second_tree": git("rev-parse", second + "^{tree}").decode().strip(),
            "runner": RUNNER, "reached_by_runner": len(runs), "read_by_builds": sorted(words[0]), "folders_read_by_build_scripts": sorted(words[1]),
            "differs_in_product": product, "differs_in_what_the_product_reads": reads, "differs_in_runner": runner,
            "differs_elsewhere_unknown": unknown, "differs_elsewhere": other,
            "same_product": not (product or reads or runner or unknown)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("first")
    parser.add_argument("second")
    parser.add_argument("--record", type=Path)
    args = parser.parse_args()
    result = compare(args.first, args.second)
    text = json.dumps(result, indent=2) + "\n"
    if args.record:
        args.record.write_text(text)
    sys.stdout.write(text)
    if not result["same_product"]:
        raise SystemExit("Not the same product: " + ", ".join(
            (result["differs_in_product"] + result["differs_in_what_the_product_reads"] + result["differs_in_runner"]
             + result["differs_elsewhere_unknown"])[:8]))


if __name__ == "__main__":
    main()
