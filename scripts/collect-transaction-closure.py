#!/usr/bin/env python3
"""Run every test that the closure plan names for the 27 transactions, once.

After scripts/prepare-dependencies.sh, run python3 scripts/collect-transaction-closure.py
in a clean Linux aarch64 checkout. One build, then each test alone in its own process.
Every log stays in the printed folder under .local/. Earlier captures of the same
checkout are named in the new one, so a repeat after a failure is visible.
Collection judges nothing: use check-transaction-closure.py --review DIR.
"""
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
PLAN = Path("docs/releases/v0.1.1-transaction-closure-plan.json")
TESTS = "crates/connect-server/tests"
FEATURES = "test-support,fault-injection"
PREFIX = "transaction-closure-"
LIMIT = 900


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def selectors(plan):
    """Each exact test once, in the order of the plan."""
    found = dict.fromkeys((t["suite"], t["test"]) for tx in plan["transactions"].values() for t in tx["tests"])
    for suite, test in found:
        if not re.fullmatch("[a-z0-9_]+", suite) or not re.fullmatch("[a-z0-9_:]+", test):
            raise ValueError(f"Bad test name {suite}::{test}")
    if not found:
        raise ValueError("The plan names no test")
    return list(found)


def build_command(tests):
    command = ["cargo", "test", "--locked", "-p", "connect-server", "--features", FEATURES,
               "--no-run", "--message-format=json"]
    for suite in dict.fromkeys(suite for suite, _ in tests):
        command += ["--test", suite]
    return command


def executables(output, tests):
    found = {}
    wanted = {suite for suite, _ in tests}
    for line in output.splitlines():
        event = json.loads(line)
        if event["reason"] != "compiler-artifact" or not event.get("executable"):
            continue
        target = event["target"]
        suite = target["name"]
        if suite not in wanted or "test" not in target["kind"]:
            continue
        if (suite in found or event["profile"]["test"] is not True
                or not target["src_path"].endswith(f"/{TESTS}/{suite}.rs")):
            raise ValueError("Ambiguous or wrong test program " + suite)
        found[suite] = event["executable"]
    if found.keys() != wanted:
        raise ValueError("Missing test programs: " + ", ".join(sorted(wanted - found.keys())))
    return found


def earlier(base, commit, present):
    """What was tried before on this commit. A repeat must not hide a failure."""
    captures = []
    for path in sorted(base.glob(PREFIX + "*/results.json")):
        if path.parent == present:
            continue
        report = json.loads(path.read_text())
        if report.get("commit") == commit:
            captures.append({"started": report["started"], "complete": report["complete"], "failed": [
                f"{run['suite']}::{run['test']}" for run in report.get("runs", []) if run.get("exit") != 0]})
    return captures


def revision():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()

    if git("status", "--porcelain", "--untracked-files=all"):
        raise ValueError("A clean checkout is required")
    return git("rev-parse", "HEAD")


def collect(folder, report):
    commit = report["commit"] = revision()
    plan = json.loads((ROOT / PLAN).read_text())
    tests = selectors(plan)
    report["plan_sha256"] = sha(ROOT / PLAN)
    report["earlier"] = earlier(folder.parent, commit, folder)
    env = {k: v for k, v in os.environ.items() if k not in ("RUST_LOG", "RUST_TEST_NOCAPTURE")}
    report["build"] = build_command(tests)
    with (folder / "cargo.jsonl").open("wb") as out, (folder / "cargo.stderr").open("wb") as err:
        report["build_exit"] = subprocess.run(report["build"], cwd=ROOT, env=env, stdout=out, stderr=err).returncode
    report["build_logs"] = {name: sha(folder / name) for name in ("cargo.jsonl", "cargo.stderr")}
    if report["build_exit"]:
        raise ValueError("Cargo failed, see cargo.stderr and cargo.jsonl")
    programs = executables((folder / "cargo.jsonl").read_text(), tests)
    report["binaries"] = {suite: sha(Path(path)) for suite, path in programs.items()}
    runs = report["runs"] = []
    for number, (suite, test) in enumerate(tests):
        command = [programs[suite], "--exact", test, "--include-ignored", "--show-output", "--test-threads=1", "--color=never"]
        name = f"{number:03}.{suite}.log"
        print(f"{number + 1}/{len(tests)} {suite}::{test}", flush=True)
        run = {"suite": suite, "test": test, "command": command, "log": name}
        runs.append(run)
        with (folder / name).open("xb") as log:
            try:
                run["exit"] = subprocess.run(command, cwd=ROOT / "crates/connect-server", env=env, stdout=log,
                                             stderr=subprocess.STDOUT, timeout=LIMIT).returncode
            except subprocess.TimeoutExpired:
                run["exit"] = None
        run["sha256"] = sha(folder / name)
    for suite, path in programs.items():
        if sha(Path(path)) != report["binaries"][suite]:
            raise ValueError("Program changed during the run: " + suite)
    if revision() != commit:
        raise ValueError("Revision changed during the run")
    if failed := [run["test"] for run in runs if run["exit"] != 0]:
        raise ValueError("Failed: " + ", ".join(failed))


def main():
    if (platform.system(), platform.machine()) != ("Linux", "aarch64"):
        raise SystemExit("Linux aarch64 required")
    base = ROOT / ".local"
    base.mkdir(exist_ok=True)
    folder = Path(tempfile.mkdtemp(dir=base, prefix=PREFIX))
    print(folder, flush=True)
    report = {"platform": platform.platform(), "machine": platform.machine(), "started": time.time(),
              "complete": False}
    try:
        collect(folder, report)
        report["complete"] = True
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        report["error"] = str(error)
        raise SystemExit(str(error)) from error
    finally:
        report["finished"] = time.time()
        (folder / "results.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
