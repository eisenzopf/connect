#!/usr/bin/env python3
"""Verify reviewed server execution links. Supply --log-dir for raw Linux trace replay."""
import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
import runpy
import subprocess

ROOT = Path(__file__).resolve().parents[1]
PROOF = ROOT / "docs/developer/connect-consultation-server-proof.json"
COLLECTOR = runpy.run_path(str(ROOT / "scripts/collect-consultation-proof.py"))
# The pre-existing 14 cloud x86 mappings have no ARM qualification.
HISTORICAL = "5fa68266322ef1f5354a64931abf92769f3629e192a5d3edec6dcf7049b9ae1c"
# Reviewed projection of 21d610dc1's capture, independent of the checkout's
# generated master. Raw logs and guest paths stay under ignored .local/.
LINUX = "e00052ee33303bd00429de31b952dffd0961589230056167660f86b6fb4282ed"
# Fingerprint the separate, independently reviewed supplemental receipt.
# A successful --review is a candidate only. Pinning requires a code review.
SUPPLEMENT = "507b1162160771300cfb66ba9eea29df42530675e16a347a797f8da2c33a44ee"
CALLERS = {
    "crates/connect-service/src/canonical_consultation.rs",
    "crates/connect-service/src/canonical_consultation_return.rs",
    "crates/connect-service/src/canonical_consultation/live.rs",
    "crates/connect-service/src/canonical_consultation/ending.rs",
    "crates/connect-service/src/canonical_media/switch_faults.rs",
    "crates/connect-server/tests/behaviour/private_support.rs",
    "crates/connect-store/src/transitions/consultation_owner.rs",
    "crates/connect-store/src/runtime_membership/topology/attempts/control.rs",
    "crates/connect-session-runtime/src/session/consultation.rs",
}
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
    require(set(report["build_logs"]) == {"cargo.jsonl", "cargo.stderr"}, "Wrong build logs")
    for name, sha in report["build_logs"].items():
        require(digest((directory / name).read_bytes()) == sha, "Wrong build log " + name)
    for stored, run in zip(linux["runs"], report["runs"], strict=True):
        path, selector = stored["source"].split("#")
        suite = Path(path).stem
        if "suite" in stored:
            suite, selector = stored["suite"], stored["selector"]
        name = f"{suite}.{selector}.log"
        require(run["log"] == name and run["exit"] == 0 and "error" not in run
                and run["command"][1:] == ["--exact", selector, "--show-output", "--test-threads=1", "--color=never"]
                and all(run[key] == value for key, value in stored.items()), "Wrong exact test " + name)
        data = (directory / name).read_bytes()
        require(digest(data) == stored["sha256"], "Wrong server log " + name)
        found = COLLECTOR["decisions"](data.decode(), selector, live)
        require(found == stored["decision_lines"], "Wrong decision attribution " + name)


def sources_current(linux):
    inputs = {key: linux["inputs"][key] for key in ("Cargo.lock", "orchestration/connect.yaml")}
    for path, sha in {**inputs, **linux["sources"]}.items():
        require(digest((ROOT / path).read_bytes()) == sha, "Stale consultation binding " + path)


def supplemental_rows(linux, pending):
    """Bind every decision to one exact compiled selector. Source paths are local."""
    cases = COLLECTOR["CASES"]
    expected = [(suite, selector) for suite in cases for selector in cases[suite]]
    require([(r["suite"], r["selector"]) for r in linux["runs"]] == expected,
            "Incomplete or duplicate consultation selectors")
    require(set(linux["binaries"]) == cases.keys(), "Wrong compiled suites")
    files = {str(COLLECTOR["TESTS"] / f"{suite}.rs") for suite in cases}
    additions = defaultdict(list)
    for run in linux["runs"]:
        source = COLLECTOR["binding"](run["suite"], run["selector"])
        require(source == run["source"], "Wrong nested source or selector")
        files.add(source.split("#")[0])
        for row in run["decision_lines"]:
            if row in pending:
                additions[row].append(source)
    require(set(linux["sources"]) == files | CALLERS, "Wrong consultation source inventory")
    sources_current(linux)
    return dict(additions)


def candidate(directory, live, pending):
    """Replay a complete capture before offering a redacted projection for review."""
    raw = (directory / "results.json").read_bytes()
    report = json.loads(raw, object_pairs_hook=unique)
    require(re.fullmatch("[0-9a-f]{40}", report["commit"]), "Invalid revision")
    require(sorted(pending) == report["open"], "Different Open consultation rows")
    build = ["cargo", "test", "--locked", "-p", "connect-server", "--features", "test-support",
             "--no-run", "--message-format=json"]
    for suite in COLLECTOR["CASES"]:
        build.extend(["--test", suite])
    require(report["build"] == build, "Wrong cargo selection")
    linux = {key: report[key] for key in ("commit", "inputs", "platform", "sources", "binaries")}
    # The guest collected exact test hashes in a clean checkout. Bind the
    # corresponding caller sources to that commit, even if HEAD has moved.
    for path in CALLERS:
        original = subprocess.check_output(["git", "show", report["commit"] + ":" + path], cwd=ROOT)
        linux["sources"][path] = digest(original)
    linux["report_sha256"] = digest(raw)
    linux["runs"] = [{key: run[key] for key in ("suite", "selector", "source", "decision_lines", "sha256")}
                     for run in report["runs"]]
    additions = supplemental_rows(linux, pending)
    require(additions == report["review_candidates"] and
            sorted(pending - additions.keys()) == report["unobserved"], "Wrong candidate mapping")
    replay(directory, linux, live)
    # The executable path in each exact command must be the one built by Cargo,
    # including for nested tests whose source stem differs from the suite.
    binaries = {}
    for line in (directory / "cargo.jsonl").read_text().splitlines():
        event = json.loads(line)
        if event["reason"] != "compiler-artifact" or not event.get("executable"):
            continue
        target = event["target"]
        suite = target["name"]
        if suite in COLLECTOR["CASES"] and "test" in target["kind"]:
            require(suite not in binaries and event["profile"]["test"] is True and
                    target["src_path"].endswith(f'/{COLLECTOR["TESTS"]}/{suite}.rs'),
                    "Wrong executable target " + suite)
            binaries[suite] = event["executable"]
    for run in report["runs"]:
        require(run["command"][0] == binaries.get(run["suite"]), "Wrong tested executable")
    return {"rows": additions, "linux": linux}


def verify(proof, live, directory=None):
    rows, linux = proof["rows"], proof["linux"]
    history = {k: v for k, v in rows.items() if k not in OBSERVED}
    require(fingerprint(history) == HISTORICAL, "Changed historical rows or unobserved rule")
    require(fingerprint(linux) == LINUX, "Changed reviewed Linux receipt")
    require(rows.keys() == history.keys() | OBSERVED and rows.keys() <= live,
            "Missing or retired consultation row")
    sources_current(linux)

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
    commits = {row: linux["commit"] for row in OBSERVED}
    receipts = [linux]
    if SUPPLEMENT is not None or "supplement" in proof:
        supplement = proof.get("supplement")
        require(fingerprint(supplement) == SUPPLEMENT, "Changed or unreviewed supplement")
        extra = supplement["linux"]
        additions = supplemental_rows(extra, live - rows.keys())
        require(additions and additions == supplement["rows"], "Wrong supplemental coverage")
        rows = {**rows, **additions}
        commits.update(dict.fromkeys(additions, extra["commit"]))
        receipts.append(extra)
    if directory is not None:
        sha = digest((directory / "results.json").read_bytes())
        matched = [r for r in receipts if r["report_sha256"] == sha]
        require(len(matched) == 1, "Wrong Linux capture")
        replay(directory, matched[0], live)
    return rows, commits


def bindings(live, directory=None):
    return verify(json.loads(PROOF.read_text(), object_pairs_hook=unique), live, directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--review", type=Path, help="Print a candidate receipt for review. Never accepts evidence.")
    mode.add_argument("--log-dir", type=Path, help="Exported directory from collect-consultation-proof.py")
    args = parser.parse_args()
    model = json.loads((ROOT / "orchestration/connect.yaml").read_text())
    retired = json.loads((ROOT / "orchestration/superseded-v2-rows.json").read_text())
    live = {r["id"] for r in model["transitions"] if "Session.consultation" in {*r["from"], *r["assign"]}}
    live -= set(retired["history_only"]) | {r["id"] for r in retired["rows"]}
    rows, observed = bindings(live, args.log_dir)
    if args.review:
        proposal = candidate(args.review, live, live - rows.keys())
        print(json.dumps(proposal, indent=2, sort_keys=True))
        raise SystemExit(0)
    mode = "Replayed exported logs" if args.log_dir else "Checked pinned links only"
    print(f"{mode}. {len(observed)} Linux additions, {len(live - rows.keys())} still open. Execution only.")
