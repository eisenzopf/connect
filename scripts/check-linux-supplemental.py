#!/usr/bin/env python3
"""Check Linux results for the original 108 supplemental checks on one revision."""
import argparse
from collections import defaultdict
from functools import cache
import hashlib
import json
from pathlib import Path
import re
import runpy
import subprocess

ROOT = Path(__file__).resolve().parents[1]
BASE = runpy.run_path(str(ROOT / "scripts/check-runtime-workstreams.py"))
require = BASE["require"]
SOURCE = "0e95362155e64e696806b1ff0d34bb49c57b129a"
LOGS = {
    "store": {"connect-store", "connect-session-runtime"},
    "durable": {"connect-durable"},
    "handoff": {"connect-installation-conformance"},
    "server": {"connect-server"},
}
OUTPUT = ROOT / "docs/releases/v0.1.1-supplemental.json"


def digest(data):
    return hashlib.sha256(data).hexdigest()


@cache
def source(path):
    return BASE["historical_blob"](SOURCE, path)


def groups():
    raw = source("docs/developer/" + BASE["SUPPLEMENTAL"])
    require(digest(raw) == BASE["SUPPLEMENTAL_DIGEST"], "Changed supplemental definitions")
    records = json.loads(raw, object_pairs_hook=BASE["unique"])
    require(len(records) == 14 and sum(len(r["checks"]) for r in records.values()) == 108,
            "Wrong supplemental scope")
    return records


def commands(records, lane):
    selections = defaultdict(list)
    for record in records.values():
        for case in record["checks"]:
            crate = case["path"].split("/")[1]
            if crate in LOGS[lane]:
                selections[crate, case["binary"]].append(case["symbol"])
    for (crate, binary), names in selections.items():
        args = ["cargo", "test", "--locked", "--offline", "-p", crate]
        if crate == "connect-durable":
            args.extend(["--release", "--features", "test-support"])
        if crate == "connect-server":
            args.extend(["--features", "test-support,fault-injection"])
        args.extend(["--lib"] if binary == "connect_store" else ["--test", binary])
        args.extend(["--", "--test-threads=1", "--show-output", "--exact", *names])
        if binary == "runtime":
            # Include only the original three exact selectors, including the
            # 100k resident Session probe. Its default ignored result fails.
            args.insert(args.index("--exact"), "--include-ignored")
        yield binary, names, " ".join(args)


def check_run(text, revision, tree, expected):
    lines = text.splitlines()
    # A locally selected linker may print its two-line launcher before Git.
    if lines[:1] == ["#!/bin/sh"]:
        require(len(lines) > 1 and re.fullmatch(
            r'exec "[^"]*/rust-lld" -flavor gnu --threads=1 "\$@"', lines[1]), "Unknown linker")
        lines = lines[2:]
    require(lines[:3] == [revision, tree, "Linux aarch64"], "Missing ordered Linux source header")
    require(not any(re.fullmatch(r"[0-9a-f]{40,64}|(?:Linux|Darwin|Windows) .+", line)
                    or line in (revision, tree) for line in lines[3:]), "Conflicting source or platform")
    require(lines[-1:] == ["EXIT 0"] and not any(line.startswith("EXIT ") for line in lines[:-1]),
            "Incomplete test batch")
    require(expected and expected[0][2] in lines, "Missing command")
    first = lines.index(expected[0][2])
    require(all(line.startswith(("Pinned sources and patch digests verified in ", "EXPECT "))
                for line in lines[3:first]), "Unexpected preamble")
    commands_seen = [line for line in lines if line.startswith("cargo test ")]
    require(commands_seen == [args for _, _, args in expected], "Wrong selector, feature or target")
    sections = re.split(r"^cargo test ", text, flags=re.M)[1:]
    require(len(sections) == len(expected), "Unexpected command count")
    for (binary, names, args), section in zip(expected, sections):
        parts = re.split(r"^[ \t]*Running +", section, flags=re.M)
        require(len(parts) == 2, "Expected one execution per command")
        build, run = parts
        require(not re.search(r"^(?:test |error[:\[]|failures:|successes:)", build, re.M),
                "Unexpected build result for " + binary)
        profile = "release" if "--release" in args.split() else "debug"
        target = "unittests src/lib" if binary == "connect_store" else "tests/" + binary
        require(re.match(re.escape(target) + r"\.rs \((?:[^\n]*/)?" + profile + r"/deps/"
                         + re.escape(binary) + r"-[a-f0-9]+\)", run), "Wrong binary " + binary)
        verdicts = re.findall(r"^test (\S+) \.\.\. (.+)$", run, re.M)
        require(sorted(verdicts) == sorted((name, "ok") for name in names),
                "Missing or failed case in " + binary)
        summary = re.findall(r"^test result: (.+)$", run, re.M)
        require(len(summary) == 1 and summary[0].startswith(
            f"ok. {len(names)} passed; 0 failed; 0 ignored;"), "Bad footer " + binary)


def verify(log_dir, lanes):
    records = groups()
    tree = subprocess.check_output(["git", "--no-replace-objects", "rev-parse", SOURCE + "^{tree}"],
                                   cwd=ROOT, text=True).strip()
    report = dict(revision=SOURCE, tree=tree, platform="Linux aarch64",
                  scope="Supplemental component tests only. No timing baseline or gate verdict.",
                  runs={}, groups={})
    verified = {}
    for lane in lanes:
        name = f"current-supp-{lane}.log"
        raw = (log_dir / name).read_bytes()
        selected = list(commands(records, lane))
        check_run(raw.decode(), SOURCE, tree, selected)
        report["runs"][lane] = dict(file=name, sha256=digest(raw),
                                    programs={k: len(v) for k, v, _ in selected})
        for key, original in records.items():
            crates = {c["path"].split("/")[1] for c in original["checks"]}
            if crates.isdisjoint(LOGS[lane]):
                continue
            require(crates <= LOGS[lane] and key not in verified, "Ambiguous assignment " + key)
            current = {p: digest(source(p)) for p in original["sources"]}
            verified[key] = dict(log=name, sha256=digest(raw), sources=current, checks=original["checks"])
            report["groups"][key] = dict(run=lane, passed=len(original["checks"]),
                                         changed_inputs=sorted(p for p in current if current[p] != original["sources"][p]))
    BASE["verify_supplemental"](BASE["read"]("connect-runtime-workstreams.json"), log_dir, verified, source)
    if set(lanes) == set(LOGS):
        require(verified.keys() == records.keys(), "Missing group")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--log-dir", type=Path)
    mode.add_argument("--commands", action="store_true", help="Print the Linux shell commands for one log")
    parser.add_argument("--lane", choices=LOGS, help="Diagnose one group of programs without updating the record")
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    if args.commands:
        if not args.lane or args.write:
            parser.error("Select one lane and omit --write")
        import shlex
        print('set -e')
        print(f'test "$(git rev-parse HEAD)" = {SOURCE}')
        print('test -z "$(git status --porcelain)"')
        print('test "$(uname -sm)" = "Linux aarch64"')
        print("git rev-parse HEAD; git rev-parse 'HEAD^{tree}'; uname -sm")
        print("ulimit -n 100000; export RUST_MIN_STACK=67108864 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0")
        print("bash scripts/prepare-dependencies.sh")
        for _, _, command in commands(groups(), args.lane):
            print("echo", shlex.quote(command))
            print(command)
        print('test -z "$(git status --porcelain)"')
        print(f'test "$(git rev-parse HEAD)" = {SOURCE}')
        print('echo "EXIT 0"')
        raise SystemExit(0)
    if args.lane and args.write:
        parser.error("A partial run cannot replace the record")
    report = verify(args.log_dir, [args.lane] if args.lane else LOGS)
    if not args.lane:
        content = json.dumps(report, indent=2) + "\n"
        if args.write:
            OUTPUT.write_text(content)
        require(OUTPUT.read_text() == content, "Changed supplemental result")
    print(sum(g["passed"] for g in report["groups"].values()), "Linux supplemental cases verified at", SOURCE)
