#!/usr/bin/env python3
"""Run the frozen replacement checks from one clean checkout on the Mac.

Run without options for the local inventory, or use --target for a named
component. Set CARGO_TARGET_DIR to the local SSD build directory. Evidence
under .local is specific to this source and suite. Browser, remote, load,
SQL budgets, the deletion audit and independent review remain separate.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile
import time

from lib.native_matrix_process import NativeOwner, publish
from lib.replacement_checks import INVENTORY, MEASURE, PUBLIC, check_results, listing, preflight, schedule

ROOT = Path(__file__).resolve().parents[1]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def source():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()

    if git("status", "--porcelain", "--untracked-files=all"):
        raise ValueError("verification needs a clean source revision")
    files = (ROOT / "Cargo.lock", ROOT / "dependencies/source-lock.json",
             ROOT / "orchestration/connect.yaml", INVENTORY)
    return dict(commit=git("rev-parse", "HEAD"), tree=git("rev-parse", "HEAD^{tree}"),
                sha256={str(p.relative_to(ROOT)): digest(p) for p in files})


def command(directory, record, name, argv):
    log = directory / f"{name}.log"
    with log.open("xb") as stream:
        result = subprocess.run(argv, cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT)
    record[name] = dict(argv=argv, exit_code=result.returncode, log_sha256=digest(log))
    if result.returncode:
        raise ValueError(f"{name} failed, see {log}")
    return log


def build(directory, record, target):
    argv = ["cargo", "test", "--locked", "--offline", "-j", "3", "--no-run",
            "--message-format=json", "-p", "connect-server", "--test", target]
    if target not in PUBLIC:
        argv += ["--features", "test-support"]
    log = command(directory, record, "build", argv)
    files = []
    with log.open() as stream:
        for line in stream:
            if not line.startswith("{"):
                continue
            event = json.loads(line)
            if (event["reason"] == "compiler-artifact" and event["target"]["name"] == target
                    and event["target"]["kind"] == ["test"] and event["profile"]["test"]
                    and event["executable"] and Path(event["manifest_path"]) ==
                    ROOT / "crates/connect-server/Cargo.toml"):
                files.append(Path(event["executable"]))
    if len(files) != 1:
        raise ValueError(f"expected one Cargo test executable for {target}")
    return files[0]


def invoke(directory, record, name, binary, args, timeout):
    work = directory / name
    work.mkdir(mode=0o700)
    log = work / "libtest.log"
    argv = [str(binary), *args]
    env = {k: os.environ[k] for k in ("HOME", "PATH", "LANG") if k in os.environ}
    env.update(CONNECT_TELEPHONY_PATH="runtime", TMPDIR=str(work))
    run = record[name] = dict(argv=argv, telephony=env["CONNECT_TELEPHONY_PATH"], timeout=timeout)
    owner = NativeOwner(argv, work / "owner", log, cwd=ROOT / "crates/connect-server", env=env)
    deadline = time.monotonic() + timeout
    try:
        while owner.poll() is None:
            if not owner.alive() or time.monotonic() >= deadline:
                raise ValueError(f"missing exit receipt or timeout for {name}")
            time.sleep(0.1)
    finally:
        run.update(owner.close(), log_sha256=digest(log))
    if (run["exit_code"] != 0 or run["forced"] or not run["original_workers_joined"]
            or not run["original_supervisor_joined"]):
        raise ValueError(f"failed or incomplete {name}, see {log}")
    return log.read_text()


def suite(directory, record, target, cases, children):
    directory.mkdir(mode=0o700)
    binary = build(directory, record, target)
    record.update(binary=str(binary), binary_sha256=digest(binary), required=cases)
    available = listing(invoke(directory, record, "listing", binary, ["--list"], 120))
    ignored = listing(invoke(directory, record, "ignored", binary, ["--list", "--ignored"], 120))
    preflight(target, cases, available, ignored, children)
    for name, batch in (("tests", [n for n in cases if n != MEASURE]),
                        ("measurement", [n for n in cases if n == MEASURE])):
        if not batch:
            continue
        # Runtime SIP fault fixtures can print SKIPPED and return success.
        # Keep successful test output visible. Run the isolated cost probe
        # explicitly, even though it is ignored during normal Cargo runs.
        args = ["--exact", "--show-output", "--color", "never", "--test-threads=1", *batch]
        if name == "measurement":
            args.append("--include-ignored")
        output = invoke(directory, record, name, binary, args, 180 * len(batch))
        measured = check_results(output, batch, available, record[name]["exit_code"])
        record[name].update(passed=len(batch), filtered_outside_selection=len(available)-len(batch))
        if measured:
            record[name]["sample"] = measured
    if digest(binary) != record["binary_sha256"]:
        raise ValueError(f"binary changed while running {target}")


def main():
    plan, children = schedule()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", choices=plan, help="check one component only")
    args = parser.parse_args()
    if (platform.system(), platform.machine()) != ("Darwin", "arm64"):
        parser.error("these local checks are scoped to the arm64 Mac")
    base = ROOT / ".local/replace-checks"
    base.mkdir(parents=True, exist_ok=True)
    directory = Path(tempfile.mkdtemp(dir=base))
    print(directory, flush=True)
    selected = [args.target] if args.target else list(plan)
    record = dict(scope="local replacement checks", selected=selected, host=platform.platform(),
                  unrun=list(selected), results={})
    try:
        record["source"] = source()
        command(directory, record, "prepare", ["bash", "scripts/prepare-dependencies.sh"])
        for target in selected:
            entry = record["results"][target] = {}
            record["unrun"].remove(target)
            try:
                suite(directory / target, entry, target, plan[target], children)
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                entry["error"] = str(error)
            print(target, entry.get("error", f"{len(plan[target])} exact cases passed"), flush=True)
            if source() != record["source"]:
                raise ValueError("source changed during verification")
        command(directory, record, "recheck", ["bash", "scripts/prepare-dependencies.sh"])
        record["complete"] = source() == record["source"] and all(
            "error" not in entry for entry in record["results"].values())
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        record["error"] = str(error)
        print(error)
    finally:
        publish(directory / "receipt.json", record)
    return 0 if record.get("complete") else 1


if __name__ == "__main__":
    raise SystemExit(main())
