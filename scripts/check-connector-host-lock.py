#!/usr/bin/env python3
"""The connector host example has a lock file of its own. This check keeps it in step with the root.

It fails when a package named in both lock files is locked there at a version the root does not lock,
or with another source or checksum, and when the [patch] sources of the example differ from the root's.
It builds nothing.
"""
import argparse
import sys
import tomllib
from pathlib import Path

HOST = Path("examples/connector-host")


def packages(lock):
    """name -> {version: (source, checksum)}"""
    found = {}
    for package in lock.get("package", []):
        found.setdefault(package["name"], {})[package["version"]] = (package.get("source"), package.get("checksum"))
    return found


def lock_differences(root_lock, host_lock):
    root, host = packages(root_lock), packages(host_lock)
    problems = []
    for name in sorted(host):
        if name not in root:
            continue
        for version, origin in sorted(host[name].items()):
            if version not in root[name]:
                problems.append(f"{name} {version}: the root locks {', '.join(sorted(root[name]))}")
            elif root[name][version] != origin:
                problems.append(f"{name} {version}: source or checksum differs from the root's")
    return problems


def patch_sources(manifest, directory, top):
    """crate -> the patched source's path, relative to the repository root."""
    found = {}
    for crate, entry in manifest.get("patch", {}).get("crates-io", {}).items():
        path = entry.get("path") if isinstance(entry, dict) else None
        found[crate] = (directory / path).resolve().relative_to(top).as_posix() if path else repr(entry)
    return found


def patch_differences(root_manifest, host_manifest, top):
    top = top.resolve()
    root = patch_sources(root_manifest, top, top)
    host = patch_sources(host_manifest, top / HOST, top)
    return [f"[patch] {crate}: root {root.get(crate)}, example {host.get(crate)}"
            for crate in sorted(set(root) | set(host)) if root.get(crate) != host.get(crate)]


def check(top):
    read = lambda path: tomllib.loads((top / path).read_text())
    return (lock_differences(read("Cargo.lock"), read(HOST / "Cargo.lock"))
            + patch_differences(read("Cargo.toml"), read(HOST / "Cargo.toml"), top))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    problems = check(parser.parse_args().root)
    for problem in problems:
        print(problem)
    print("connector host lock: " + ("differs from the root" if problems else "in step with the root"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
