#!/usr/bin/env python3
"""Verify reviewed server execution links. Supply --log-dir for raw Linux trace replay."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import runpy

ROOT = Path(__file__).resolve().parents[1]
PROOF = ROOT / "docs/developer/connect-consultation-server-proof.json"
COLLECTOR = runpy.run_path(str(ROOT / "scripts/collect-consultation-proof.py"))
# The pre-existing 14 cloud x86 mappings have no ARM qualification.
HISTORICAL = "5fa68266322ef1f5354a64931abf92769f3629e192a5d3edec6dcf7049b9ae1c"
# Reviewed projection of 21d610dc1's capture, independent of the checkout's
# generated master. Raw logs and guest paths stay under ignored .local/.
LINUX = "e00052ee33303bd00429de31b952dffd0961589230056167660f86b6fb4282ed"
OBSERVED = {"ORCH-CONSULT/cancel-preparing", "ORCH-CONSULT/consult.refused",
            "ORCH-CONSULT/handoff-published", "ORCH-CONSULT/prepare-deadline-preparing",
            "ORCH-HANDOFF/begin-linked-heard"}


def require(ok, why):
    if not ok:
        raise ValueError(why)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "Duplicate consultation evidence key")
    return result


def digest(data):
    return hashlib.sha256(data).hexdigest()


def fingerprint(item):
    return digest(json.dumps(item, sort_keys=True).encode())


def replay(directory, linux, live):
    raw = (directory / "results.json").read_bytes()
    require(digest(raw) == linux["report_sha256"], "Wrong Linux capture")
    report = json.loads(raw, object_pairs_hook=unique)
    require(report["complete"] is True and report["build_exit"] == 0
            and report["machine"] == "aarch64" and report["platform"].startswith("Linux-")
            and report["environment"]["RUST_LOG"] == COLLECTOR["TARGET"] + "=debug"
            and all(report[key] == linux[key] for key in ("commit", "inputs", "binaries", "platform")),
            "Incomplete or different Linux capture")
    for name, sha in report["build_logs"].items():
        require(digest((directory / name).read_bytes()) == sha, "Wrong build log " + name)
    for stored, run in zip(linux["runs"], report["runs"], strict=True):
        path, selector = stored["source"].split("#")
        name = f"{Path(path).stem}.{selector}.log"
        require(run["log"] == name and run["exit"] == 0 and "error" not in run
                and run["command"][1:] == ["--exact", selector, "--show-output", "--test-threads=1", "--color=never"]
                and all(run[key] == value for key, value in stored.items()), "Wrong exact test " + name)
        data = (directory / name).read_bytes()
        require(digest(data) == stored["sha256"], "Wrong server log " + name)
        found = COLLECTOR["decisions"](data.decode(), selector, live)
        require(found == stored["decision_lines"], "Wrong decision attribution " + name)


def verify(proof, live, directory=None):
    rows, linux = proof["rows"], proof["linux"]
    history = {k: v for k, v in rows.items() if k not in OBSERVED}
    require(fingerprint(history) == HISTORICAL, "Changed historical rows or unobserved rule")
    require(fingerprint(linux) == LINUX, "Changed reviewed Linux receipt")
    require(rows.keys() == history.keys() | OBSERVED and rows.keys() <= live,
            "Missing or retired consultation row")
    inputs = {key: linux["inputs"][key] for key in ("Cargo.lock", "orchestration/connect.yaml")}
    for path, sha in {**inputs, **linux["sources"]}.items():
        require(digest((ROOT / path).read_bytes()) == sha, "Stale consultation binding " + path)

    # Report a distinct selector once per rule even when the same test
    # reaches that decision twice. Never infer an adjacent row or a sibling.
    attributed = defaultdict(list)
    for run in linux["runs"]:
        path, name = run["source"].split("#")
        require(path in linux["sources"] and (ROOT / path).read_text().count(f"\nasync fn {name}() {{") == 1,
                "Missing exact consultation selector " + name)
        for row in run["decision_lines"]:
            require(row in live, "Trace names an inactive consultation row " + row)
            if row in OBSERVED:
                attributed[row].append(run["source"])
    require(attributed == {row: rows[row] for row in OBSERVED}, "Wrong rule-to-test binding")
    if directory is not None:
        replay(directory, linux, live)
    return rows, OBSERVED


def bindings(live, directory=None):
    return verify(json.loads(PROOF.read_text(), object_pairs_hook=unique), live, directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, help="Exported directory from collect-consultation-proof.py")
    args = parser.parse_args()
    model = json.loads((ROOT / "orchestration/connect.yaml").read_text())
    retired = json.loads((ROOT / "orchestration/superseded-v2-rows.json").read_text())
    live = {r["id"] for r in model["transitions"] if "Session.consultation" in {*r["from"], *r["assign"]}}
    live -= set(retired["history_only"]) | {r["id"] for r in retired["rows"]}
    rows, observed = bindings(live, args.log_dir)
    mode = "Replayed exported logs" if args.log_dir else "Checked pinned links only"
    print(f"{mode}. {len(observed)} Linux additions, {len(live - rows.keys())} still open. Execution only.")
