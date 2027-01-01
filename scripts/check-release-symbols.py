#!/usr/bin/env python3
"""Check that a release server program holds no function that exists only for tests.

Reads the program's symbols with `nm`. Two kinds of names are refused: any name with
`_for_test`, `test_support` or `fault_injection` in it, and anything in a module of ours that the
sources compile only for a test feature. Those modules are read from the sources, so a new one needs
no entry here, and they are compared by their whole path: an ordinary function may have the name of a
test module elsewhere. The program must hold a function of every crate in NEEDED, and every name of
ours must be readable: a stripped or a wrong program proves nothing.

An inlined function leaves no symbol. This does not replace the check of the build's features.
"""
import argparse
from pathlib import Path
import re
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[1]
NAMES = re.compile(r"_for_test|test_support|fault_injection")
HASH = re.compile(r"(?<=\w)\[[0-9a-f]{9,16}\]")
STUB = re.compile(r"__(_?_(?:R|ZN).+)_veneer")
NEEDED = ("connect_server", "connect_service", "connect_store", "connect_durable")
MODULE = re.compile(r"((?:^[ \t]*#\[[^\n]*\]\n)*)^([ \t]*)(?:pub(?:\([^)]*\))? )?mod (\w+)\s*([;{])", re.M)
FILE = re.compile(r'#\[path = "([^"]+)"\]')
FEATURE = r'feature = "(?:test-support|fault-injection)"'
GATE = re.compile(rf"#\[cfg\((?:{FEATURE}|(?:any|all)\((?:(?:test|{FEATURE})(?:, )?)+\))\)\]")
UNIT = "#[cfg(test)]"  # Cargo never builds these into a program.


def roots(crate):
    """The name and the first source file of everything that a crate of ours builds."""
    manifest = tomllib.loads((crate / "Cargo.toml").read_text())
    package = manifest["package"]["name"]
    library = manifest.get("lib", {})
    programs = [(program["name"], program["path"]) for program in manifest.get("bin", []) if "path" in program]
    found = [(library.get("name", package), library.get("path", "src/lib.rs")), (package, "src/main.rs"), *programs,
             *((source.stem, source.relative_to(crate)) for source in crate.glob("src/bin/*.rs"))]
    return {(name.replace("-", "_"), crate / source) for name, source in found if (crate / source).is_file()}


def walk(text, source, own, path):
    """Every module below `path` as (its path, is it only for tests), in the way the compiler finds its file.

    `own` is the directory of the module's own child files.
    """
    end = 0
    for found in MODULE.finditer(text):
        attributes, indent, name, opening = found.groups()
        if found.start() < end:
            continue  # Inside an inline module, which has been walked already.
        child, file = f"{path}::{name}", FILE.search(attributes)
        if opening == "{":
            close = re.compile(rf"^{indent}\}}|\}}[ \t]*$", re.M).search(text, found.end())
            end = close.end() if close else len(text)
        if UNIT in attributes:
            continue
        gated = bool(GATE.search(attributes))
        yield child, gated
        if gated:
            continue  # Everything below it starts with its path.
        if opening == "{":
            yield from walk(text[found.end():end], source, own / name, child)
            continue
        choices = [source.parent / file[1]] if file else [own / f"{name}.rs", own / name / "mod.rs"]
        below = next((choice for choice in choices if choice.is_file()), None)
        if below is None:
            raise ValueError(f"The source of module {child} is not found")
        apart = not file and below.name != "mod.rs"
        yield from walk(below.read_text(), below, below.with_suffix("") if apart else below.parent, child)


def test_modules(crates):
    """The paths of modules that only a test build holds, and those a production build has too."""
    gated, plain = set(), set()
    for manifest in crates.glob("*/Cargo.toml"):
        for name, source in roots(manifest.parent):
            for path, only_tests in walk(source.read_text(), source, source.parent, name):
                (gated if only_tests else plain).add(path)
    return gated - plain, gated & plain


def written(module):
    """The module's path as Rust's present scheme writes it into a symbol: `Nt` for each module, the crate, the parts.

    This also shows a method that a test module adds to a type of another module. The readable form hides that.
    A function of the same path has `Nv` in place of the last `Nt`.
    """
    parts = [rf"(?:s[0-9A-Za-z]*_)?{len(part)}_?{re.escape(part)}" for part in module.split("::")]
    return "Nt" * (len(parts) - 1) + "C" + "".join(parts)


def names(listing):
    """The names in the output of `nm`, in its order."""
    return [found[1] for found in re.finditer(r"^[0-9a-fA-F]*[ \t]+\S[ \t]+(.+)$", listing, re.M)]


def judge(listing, readable, modules):
    """The test-only names among the output of `nm`, given the same output demangled."""
    # Some demanglers write the hash of a crate behind its name.
    pairs = dict(zip(names(listing), (HASH.sub("", name) for name in names(readable)), strict=True))
    for crate in NEEDED:
        if not any(crate + "::" in name for name in pairs.values()):
            raise ValueError("No function of " + crate + " is readable: stripped, or another program")
    for raw in pairs:
        # The ARM64 linker's stub for a far jump, which no nm demangles, is judged as the name it jumps to.
        if (stub := STUB.fullmatch(raw)) and stub[1] in pairs:
            pairs[raw] = pairs[stub[1]]
    for raw, name in pairs.items():
        if raw == name and "connect_" in raw and raw.lstrip("_").startswith(("R", "ZN")):
            raise ValueError("This nm cannot read the name " + raw)
    if not modules:
        raise ValueError("The sources name no test module")
    encoded = re.compile("|".join(map(written, sorted(modules))))
    plain = re.compile(rf"(?<![\w:])(?:{'|'.join(map(re.escape, sorted(modules)))})::")
    return {raw: name for raw, name in sorted(pairs.items())
            if NAMES.search(raw) or encoded.search(raw) or plain.search(name)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("program", type=Path)
    program = parser.parse_args().program
    listing, readable = (subprocess.run(["nm", "--no-sort", *option, str(program)], capture_output=True, text=True,
                                        check=True).stdout for option in ([], ["--demangle"]))
    modules, shared = test_modules(ROOT / "crates")
    found = judge(listing, readable, modules)
    for raw, name in found.items():
        print(f"{name}  [{raw}]")
    print(f"{program}: {len(listing.splitlines())} symbols, {len(modules)} test modules looked for, "
          f"{len(found)} test-only names.")
    if shared:
        print("Not looked for, a production module has the same path: " + ", ".join(sorted(shared)))
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
