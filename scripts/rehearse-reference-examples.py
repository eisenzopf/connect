#!/usr/bin/env python3
"""Run the curl examples of docs/reference/http-examples.md against one `connect` binary.

Every `sh` block runs in page order in one shell, in a new private directory. The
script then sends each command that the HTTP reference marks as media-peer only
and expects 501. The report names the binary and platform. It is a rehearsal
record and never marks a task as done.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import runpy
import signal
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
PAGE = ROOT / "docs/reference/http-examples.md"
SCOPE = {
    "connection.update": '{cid: $cid, sid: "sess_example", connid: "conn_example", operation_id: "peer-only-1", expected_revision: 0}',
    "connection.end": '{cid: $cid, sid: "sess_example", connid: "conn_example", operation_id: "peer-only-2", expected_revision: 0}',
    "stream.subscribe": '{cid: $cid, sid: "sess_example", connid: "conn_example", operation_id: "peer-only-3", expected_revision: 0}',
    "stream.unsubscribe": '{cid: $cid, sid: "sess_example", connid: "conn_example", operation_id: "peer-only-4", expected_revision: 0}',
    "dtmf.send": '{cid: $cid, sid: "sess_example", connid: "conn_example", operation_id: "peer-only-5"}',
}
PAYLOAD = {
    "connection.update": {"action": "mute"},
    "connection.end": {"reason_code": 0, "reason": "done"},
    "stream.subscribe": {"subscriptions": [{"strm_id": "strm_example"}]},
    "stream.unsubscribe": {"strm_ids": ["strm_example"]},
    "dtmf.send": {"digits": "1", "duration_ms": 100, "method": "rfc4733"},
}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", type=Path, required=True, help="The installed or built connect program")
    parser.add_argument("--output", type=Path, help="Write the JSON report here")
    options = parser.parse_args()
    binary = options.binary.resolve(strict=True)
    blocks = re.findall(r"^```sh\n(.*?)^```$", PAGE.read_text(), re.M | re.S)
    peer_only = sorted(runpy.run_path(str(ROOT / "scripts/generate-reference-pages.py"))["PEER_ONLY"])
    assert blocks and peer_only == sorted(SCOPE)

    script = ["set -euo pipefail"]
    for number, block in enumerate(blocks, 1):
        script += [f"echo '== block {number}'", block]
    # The page's last block stops the server, so these commands go in front of it.
    for name in peer_only:
        script.insert(-2, f"""connect_command reviews {name} '{json.dumps(PAYLOAD[name])}' \\
  "$(jq -n --arg cid "$CID" '{SCOPE[name]}')" > peer-only.json
echo "peer-only {name} $(jq -r '(.envelopes[-1].payload // .problem) | "\\(.code) \\(.category)/\\(.reason)"' peer-only.json)" """)

    with tempfile.TemporaryDirectory(prefix="connect-examples-") as directory:
        names = Path(directory, "bin")
        names.mkdir()
        (names / "connect").symlink_to(binary)
        environment = {key: os.environ[key] for key in ("HOME", "LANG", "TMPDIR") if key in os.environ}
        environment["PATH"] = f"{names}:{os.environ['PATH']}"
        work = Path(directory, "work")
        work.mkdir(mode=0o700)
        run = subprocess.Popen(["bash", "-c", "\n".join(script)], cwd=work, env=environment, text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            output, _ = run.communicate(timeout=180)
        finally:
            try:
                os.killpg(run.pid, signal.SIGKILL)  # Only this rehearsal's own server.
            except ProcessLookupError:
                pass
    refused = dict(re.findall(r"^peer-only (\S+) (.*?)\s*$", output, re.M))
    passed = run.returncode == 0 and all(refused.get(name, "").startswith("501 ") for name in peer_only)
    print(output)
    report = dict(format="connect/reference-example-rehearsal/1", passed=passed, exit_code=run.returncode,
                  blocks=len(blocks), blocks_reached=output.count("== block "), peer_only=refused,
                  page_sha256=hashlib.sha256(PAGE.read_bytes()).hexdigest(),
                  binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                  platform=f"{platform.system()} {platform.machine()}", task_complete=False)
    print(json.dumps(report, indent=1))
    if options.output:
        options.output.write_text(json.dumps(report, indent=1) + "\n")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
