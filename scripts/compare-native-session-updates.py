#!/usr/bin/env python3
"""Compare one broad and one selective signed native handoff on a local ARM Mac."""

import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
TEST = (
    "canonical_native_connections::consultation::groups::handoff::"
    "signed_native_session_observe_owner_comparison"
)
TAGS = {
    "setup": "native-handoff-comparison-setup ",
    "control": "native-handoff-pilot-control ",
    "media": "native-handoff-pilot-media ",
    "updates": "native-handoff-pilot-updates ",
}


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def output(*cmd):
    return subprocess.check_output(cmd, cwd=ROOT, text=True).strip()


def measure(binary, folder, mode, env, source, binary_hash):
    env = dict(env, CONNECT_NATIVE_SESSION_UPDATE_MODE=mode)
    logfile = folder / (mode + ".log")
    started = datetime.now(timezone.utc).isoformat()
    print(f"{started} Starting {mode}", flush=True)
    with logfile.open("x") as log:
        result = subprocess.run(
            [str(binary), TEST, "--exact", "--ignored", "--nocapture", "--test-threads=1"],
            cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
        )
    ended = datetime.now(timezone.utc).isoformat()
    records = {key: [] for key in TAGS}
    passed = False
    for line in logfile.read_text(errors="replace").splitlines():
        if line.startswith("test result: ok. 1 passed; 0 failed"):
            passed = True
        for key, tag in TAGS.items():
            if tag in line:
                records[key].append(json.loads(line.split(tag, 1)[1]))
    receipt = {
        "mode": mode, "owner": "rust-owner", "revision": source, "binary_sha256": binary_hash,
        "log_sha256": sha256(logfile), "started_utc": started, "ended_utc": ended,
        "exit": result.returncode, "test_passed": passed and result.returncode == 0,
        **{key: values[0] if len(values) == 1 else None for key, values in records.items()},
    }
    (folder / (mode + ".json")).write_text(json.dumps(receipt, indent=2) + "\n")
    usable = receipt["test_passed"] and all(len(values) == 1 for values in records.values())
    print(f"{ended} {mode} test_passed={receipt['test_passed']} complete_receipts={usable}", flush=True)
    return usable


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="locally built gate6_canonical_runtime with test-support")
    parser.add_argument("output", type=Path, help="new directory under .local for raw private evidence")
    args = parser.parse_args()
    if (platform.system(), platform.machine()) != ("Darwin", "arm64"):
        parser.error("this comparison requires an ARM Mac")
    binary = args.binary.resolve(strict=True)
    folder = args.output.resolve()
    if not folder.is_relative_to((ROOT / ".local").resolve()):
        parser.error("write raw data under this checkout's ignored .local directory")
    if output("git", "status", "--porcelain"):
        parser.error("commit the measured sources before running the pair")
    if TEST + ": test" not in output(str(binary), "--list").splitlines():
        parser.error("the supplied binary does not contain the signed handoff fixture")
    source, binary_hash = output("git", "rev-parse", "HEAD"), sha256(binary)
    folder.mkdir(parents=True, exist_ok=False)
    env = os.environ.copy()
    for key in ("CONNECT_GATE6_EXTERNAL_SDK", "CONNECT_GATE6_NODE_MOVEMENTS",
                "CONNECT_GATE6_PYTHON_MOVEMENTS", "CONNECT_NATIVE_SESSION_HANDOFF_PILOT"):
        env.pop(key, None)
    env.update(
        CONNECT_NATIVE_SESSION_HANDOFF_COMPARISON="rust-owner",
        CONNECT_GATE6_NATIVE_DIAGNOSTICS="1",
        RUST_LOG="warn,connect_service::canonical_handoff=debug",
        TMPDIR=output("/usr/bin/getconf", "DARWIN_USER_TEMP_DIR"),
    )
    # Use the same lock as the native Media fixture runner so both arms are isolated.
    with Path("/tmp/connect-cos03-local-media.lock").open("a") as gate:
        fcntl.flock(gate, fcntl.LOCK_EX)
        results = []
        for mode in ("broad", "selective"):
            results.append(measure(binary, folder, mode, env, source, binary_hash))
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
