#!/usr/bin/env python3
"""Verify reviewed server execution links. Supply --log-dir for raw Linux trace replay.

Use --additional --review DIR for a candidate from collect-consultation-proof.py
--additional. After independent review, append the projection to the proof's
additional array and its fingerprint to ADDITIONAL_PINS in the same change.
Use --linked --review DIR for the separate signed linked handoff. Pin this
projection under linked with LINKED_PIN only after independent review.
Use --settled --review DIR for the separate pending move at return. Only
an independently reviewed receipt may be added under settled with SETTLED_PIN.
Use --revoked --review DIR for both revoked handoffs together. Review the
distinct traces and callers before setting revoked and REVOKED_PIN.
Use --renew --review DIR for a run of every case on one frozen revision. Add
the projection under renewed and set RENEWED_PIN only after independent review.
The earlier receipts then stay as history, and only the renewed one is bound to
the present sources, without any exemption.
"""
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
ADDITIONAL_PINS = ("bd864efc8533da54070e83efa682d87519a3129c7e0dfd1edb980bf2d1a55e38",)
LINKED_PIN = "158ed0312980a871f202773b3c489494afb65eed91807bf3733fdd3e5f384554"
SETTLED_PIN = "0b89da59f73643757300a75aa3e766a1ab5a9f8de4d9e91cb36c4323e7766abf"
REVOKED_PIN = "8bb0cbf02d94dd229dd02277b0c39b40410d1edb2ff7b00e47ef8ccb335ebe27"
RENEWED_PIN = None
# Exact (tested commit, caller path) -> (reviewed current SHA-256, reviewer,
# reason). A later edit needs fresh review. Never exempt YAML, Cargo, or the
# test selectors. These approvals preserve historical execution links only.
_BASE = "21d610dc17464b670dad8f605e3bc09d58db6d75"
_SUPPLEMENT = "96c774367d200867e4c2e81f62916d1617d84ef3"
REVIEWED_DRIFT = {
    (_SUPPLEMENT, "crates/connect-service/src/canonical_consultation.rs"): (
        "740519be0f0dfb53731aeb21dec19c3f6f7ff8c0b992b170e2e01dfa1cebd1a4",
        "review_fuzz + version", "Test-only hold of the exact successful private switch report"),
    (_SUPPLEMENT, "crates/connect-service/src/canonical_consultation_return.rs"): (
        "2814a4f9d6b60a825e494ba477484b3c6df0e11d15f677863dbd78bc8e602381",
        "review_fuzz + version", "Test-only hold of the exact successful return report"),
}
for _tested in (_BASE, _SUPPLEMENT):
    REVIEWED_DRIFT[_tested, "crates/connect-service/src/canonical_consultation/live.rs"] = (
        "77f373fd47a12579273822813a863c9b4c98b4d4024709a1ad24558bc89c54da",
        "review_repairs + version", "Physical owner settles fenced handoffs. Preserve refused returns.")
    REVIEWED_DRIFT[_tested, "crates/connect-session-runtime/src/session/consultation.rs"] = (
        "782babce23c7b895e71f651330d64a7c756f20342ef708055a29f67661ece88c",
        "review_repairs + version", "Additional revoked-cut path for an exact reserved follower")

# The linked and pending-move traces predate the new physical lease veto.
# Preserve only their original, unrevoked executions. --review still requires
# exact live sources, including when reviewing a new revoked-at-cut trace.
_LINKED = "d4abcc9dc562ea3c1dade9584005865e4c0b4fa2"
_SETTLED = "c84ccf99c86e8f20feb0d8185cebbdf304a289de"
_HANDOFF = "crates/connect-service/src/canonical_handoff.rs"
_BINDING = "crates/connect-service/src/session_runtime/attachments.rs"
_SHADOW = "crates/connect-service/src/session_runtime/shadow_replace.rs"
# The original pending-move run predates the public pre-cut cancellation
# ordering change in bc1a769af. Keep that evidence bound to its source.
_OBSERVATION = "crates/connect-service/src/canonical_media/owner_revocation.rs"
_FINISH = "crates/connect-service/src/session_runtime/replace/settlement.rs"
HISTORICAL_HANDOFF = {_LINKED: {_HANDOFF, _BINDING, _SHADOW}, _SETTLED: {_BINDING, _SHADOW, _OBSERVATION, _FINISH}}
# The original settlement capture predates the signed snapshot replan.
# Keep its decision evidence only. It cannot demonstrate a fresh read retry.
_ROSTER = "crates/connect-store/src/runtime_membership/snapshots.rs"
HISTORICAL_HANDOFF[_SETTLED].add(_ROSTER)
REVIEWED_DRIFT[_SETTLED, _ROSTER] = (
    "93056695965410d4c99a001298fbe882af50d81d9a065c31f754c44e9c19d3b6",
    "review_repairs + review_fuzz", "Classify drift at final roster verification. "
    "The original capture covers terminal settlement and the remaining member's view.")
REVIEWED_DRIFT[_SETTLED, _OBSERVATION] = (
    "0e7f6c18053ffca1c0c4593746f6878e08fae7b5e10440d490c52b835d021760",
    "review_fuzz + review_repairs", "Preserve the cancelled native Start join. The native primary has no SIP loss arm or phone authority override.")
REVIEWED_DRIFT[_SETTLED, _FINISH] = (
    "7703425e685b1d83b529ca3dabaed672390d0d12d40a43c5666e819c19ea7fe6",
    "review_fuzz + version", "Park pre-cut cancellation without blocking the ordered writer")
for _tested in HISTORICAL_HANDOFF:
    REVIEWED_DRIFT[_tested, _BINDING] = (
        "f71982684ccdca7ab54d1f4f6c7ca71f701b2e32c3257f97c421fbc9435424b0",
        "review_fuzz + version", "Exact detached witness and applied revocation role handling")
    REVIEWED_DRIFT[_tested, _SHADOW] = (
        "060a47ec2bf70781ad367b6b1c9e73892ff181f429ea186f6c67e2cccae6eb7e",
        "review_fuzz + version", "Forward physical lease at publication of a transfer only")

# The revoked capture does not cover earlier binding or shadow changes.
_REVOKED = "3600d26001ce78c4cf5e2ce9b63492cde25ee736"
_CREDENTIAL = "crates/connect-store/src/peer_authority/credential_witness.rs"
_DECISIONS = "crates/connect-store/src/transitions/actions.rs"
HISTORICAL_HANDOFF[_REVOKED] = {_CREDENTIAL, _DECISIONS}
# The two linked traces retain their original source digests. Neither
# demonstrates refusal of an unlinked worker that stopped before Begin.
_FINAL_CUT = "crates/connect-service/src/canonical_handoff/managed_final.rs"
_STORE_HANDOFF = "crates/connect-store/src/transitions/native_handoffs.rs"
for _tested in (_LINKED, _REVOKED):
    HISTORICAL_HANDOFF[_tested].update({_HANDOFF, _FINAL_CUT, _STORE_HANDOFF})
    REVIEWED_DRIFT[_tested, _HANDOFF] = (
        "2e1621d8305c42a93ad02ad1bdb203dae87c20fc8c5b6c19a6fdce74d4cd660c",
        "review_fuzz + version", "Post-publication test pause and captured registration as previously reviewed. The new unlinked refusal cannot settle a linked handoff.")
    REVIEWED_DRIFT[_tested, _FINAL_CUT] = (
        "8a449f178b71cf294ca1aacdbdd3e2122df08c1a1b77318d1b516faa8a966f64",
        "review_fuzz + version", "Report phase and original binding for pre-Begin errors. No change to cut eligibility.")
    REVIEWED_DRIFT[_tested, _STORE_HANDOFF] = (
        "534bdbadb1f4a1743810b252518cbaf7f7eb24fe0c8c2c9a41d63671cb0fba0f",
        "review_fuzz + review_repairs", "Historical linked evidence only. Neither trace exercises the unlinked refusal or the event after a busy pre-dispatch BEGIN.")
REVIEWED_DRIFT[_REVOKED, _DECISIONS] = (
    "3ed21131e02fa10a5a6f12a5b49af5223156f6f9a1ea4dfeb90134ee8df5a549",
    "review_repairs + version", "TX-018 rejects unattributed application reconciliation. "
    "Both historical handoff tests only submit, Get and replay. Get returns before the changed decision branch.")
REVIEWED_DRIFT[_REVOKED, _CREDENTIAL] = (
    "97eaee811de98bfbff841cbbec104ed0c2aeaee59fe2449e25d71b1d8f09c72f",
    "review_fuzz + coordinator", "The added installed_route helper only runs for a SIP predecessor. Both revoked handoffs used native sources.")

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
ADDITIONAL_CALLERS = CALLERS | {
    "crates/connect-service/src/canonical_media/lifetime.rs",
    "crates/connect-service/src/canonical_media/continuation_fixture.rs",
    "crates/connect-service/src/canonical_native/worker.rs",
}
# The signed linked case exercises both admissions, exact membership
# confirmation, status and replay. Pin those callers only in this receipt.
LINKED_CALLERS = CALLERS | {
    "crates/connect-client/src/canonical.rs",
    "crates/connect-client/src/canonical/http.rs",
    "crates/connect-service/src/canonical_handoff/managed_final.rs",
    "crates/connect-service/src/session_runtime/attachments.rs",
    "crates/connect-store/src/peer_authority/connection_media/handoff/session_owner/admission.rs",
    "crates/connect-client/src/canonical/calls.rs",
    "crates/connect-server/tests/behaviour/replace_support.rs",
    "crates/connect-server/tests/support/canonical_listener_fixture.rs",
    "crates/connect-server/tests/support/canonical_native_connections/identities.rs",
    "crates/connect-server/tests/support/canonical_native_connections/consultation/groups/replacement/decoded_readiness/audio.rs",
    "crates/connect-service/src/canonical_handoff.rs",
    "crates/connect-service/src/canonical_operations.rs",
    "crates/connect-service/src/canonical_transitions.rs",
    "crates/connect-service/src/session_runtime.rs",
    "crates/connect-service/src/session_runtime/membership_journal/host.rs",
    "crates/connect-service/src/session_runtime/membership_journal/topology.rs",
    "crates/connect-service/src/session_runtime/routed_carriers.rs",
    "crates/connect-service/src/session_runtime/shadow_replace.rs",
    "crates/connect-service/src/session_runtime/shadow_status.rs",
    "crates/connect-session-runtime/src/membership/lifecycle/staging/proposal.rs",
    "crates/connect-session-runtime/src/session.rs",
    "crates/connect-session-runtime/src/session/admission.rs",
    "crates/connect-session-runtime/src/session/cut.rs",
    "crates/connect-session-runtime/src/session/publication.rs",
    "crates/connect-store/src/runtime_membership/topology.rs",
    "crates/connect-store/src/transitions/handoff_control.rs",
    "crates/connect-store/src/transitions/native_handoffs.rs",
}
# The move-at-return case additionally exercises actual signed device
# replacement, HTTP preparation reads and native withdrawal after departure.
SETTLED_CALLERS = ADDITIONAL_CALLERS | {
    "crates/connect-client/src/canonical.rs",
    "crates/connect-client/src/canonical/calls.rs",
    "crates/connect-client/src/canonical/http.rs",
    "crates/connect-server/tests/behaviour/replace_support.rs",
    "crates/connect-server/tests/support/canonical_listener_fixture.rs",
    "crates/connect-server/tests/support/canonical_native_connections/identities.rs",
    "crates/connect-server/tests/support/canonical_native_connections/consultation/groups/replacement/decoded_readiness/audio.rs",
    "crates/connect-service/src/lib.rs",
    "crates/connect-service/src/canonical_operations.rs",
    "crates/connect-service/src/canonical_operations/preparation.rs",
    "crates/connect-service/src/canonical_transitions.rs",
    "crates/connect-service/src/canonical_media/owner_revocation.rs",
    "crates/connect-service/src/canonical_replacement.rs",
    "crates/connect-service/src/session_runtime.rs",
    "crates/connect-service/src/session_runtime/attachments.rs",
    "crates/connect-service/src/session_runtime/replace/admission.rs",
    "crates/connect-service/src/session_runtime/replace/settlement.rs",
    "crates/connect-service/src/session_runtime/replace_adapter.rs",
    "crates/connect-service/src/session_runtime/replace_preparation.rs",
    "crates/connect-service/src/session_runtime/replace_submit.rs",
    "crates/connect-service/src/session_runtime/routed_carriers.rs",
    "crates/connect-service/src/session_runtime/shadow_replace.rs",
    "crates/connect-session-runtime/src/session.rs",
    "crates/connect-session-runtime/src/session/admission.rs",
    "crates/connect-session-runtime/src/session/topology.rs",
    "crates/connect-session-runtime/src/session/appearance.rs",
    "crates/connect-store/src/sessions.rs",
    "crates/connect-store/src/runtime_membership/snapshots.rs",
    "crates/connect-store/src/transitions/native_replacements.rs",
}
# Both issued cuts, credential revocation, physical continuity and the
# historical operation receipt are part of the two-selector binding.
REVOKED_CALLERS = LINKED_CALLERS | ADDITIONAL_CALLERS | {
    "crates/connect-service/src/canonical_media/consultation.rs",
    "crates/connect-store/src/peer_authority/connection_media/session_offer/successor.rs",
    "crates/connect-store/src/runtime_membership/topology/attempts.rs",
    "crates/connect-store/src/transitions/rows.rs",
    "crates/connect-service/src/lib.rs",
    "crates/connect-service/src/canonical_handoff/parties.rs",
    "crates/connect-service/src/canonical_media/credential_refresh.rs",
    "crates/connect-service/src/canonical_native/attempt.rs",
    "crates/connect-service/src/canonical_native/running.rs",
    "crates/connect-session-runtime/src/session/topology.rs",
    "crates/connect-store/src/identity.rs",
    "crates/connect-store/src/identity/direct.rs",
    "crates/connect-store/src/identity/grants.rs",
    "crates/connect-store/src/peer_authority/connection_media/registry.rs",
    "crates/connect-store/src/peer_authority/connection_media/session_offer.rs",
    "crates/connect-store/src/peer_authority/connection_media/session_offer/credential.rs",
    "crates/connect-store/src/peer_authority/connection_media/session_offer/read.rs",
    "crates/connect-store/src/peer_authority/connection_media/session_offer/signed.rs",
    "crates/connect-store/src/peer_authority/connection_projection/session_offer.rs",
    "crates/connect-store/src/peer_authority/credential_witness.rs",
    "crates/connect-store/src/peer_authority/credential_witness/index.rs",
    "crates/connect-store/src/runtime_membership/presence.rs",
    "crates/connect-store/src/transitions/actions.rs",
}
OBSERVED = {"ORCH-CONSULT/cancel-preparing", "ORCH-CONSULT/consult.refused",
            "ORCH-CONSULT/handoff-published", "ORCH-CONSULT/prepare-deadline-preparing",
            "ORCH-HANDOFF/begin-linked-heard"}


PRODUCT = ("crates", "patches", "dependencies", "Cargo.toml", "Cargo.lock", "rust-toolchain.toml",
           "orchestration/connect.yaml")
RENEWED_CALLERS = CALLERS | ADDITIONAL_CALLERS | LINKED_CALLERS | SETTLED_CALLERS | REVOKED_CALLERS | {
    # Who holds the conversation, and for how long, while something is saved.
    "crates/connect-durable/src/worker_commit.rs",
    "crates/connect-service/src/session_runtime/membership_journal/host.rs",
    "crates/connect-service/src/session_runtime/membership_journal/receipt.rs",
    "crates/connect-store/src/session_admission.rs",
    "crates/connect-store/src/transitions/admission.rs",
}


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


def trees(revision):
    """Git's own names for everything that a frozen revision is built from."""
    found = {}
    for path in PRODUCT:
        name = subprocess.run(["git", "rev-parse", "--verify", "--quiet", f"{revision}:{path}"],
                              cwd=ROOT, text=True, capture_output=True).stdout.strip()
        require(re.fullmatch("[0-9a-f]{40}", name), f"Missing {path} in {revision}")
        found[path] = name
    return found


def product_current(linux):
    """Nothing that could change the server may differ from the captured revision."""
    require(linux["trees"].keys() == set(PRODUCT), "Wrong captured product")
    changed = [path for path, name in trees("HEAD").items() if name != linux["trees"][path]]
    changed += subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=all", "--", *PRODUCT],
                                       cwd=ROOT, text=True).splitlines()
    require(not changed, "Renewed receipt predates a change: " + ", ".join(changed[:5]))


def renewed_rows(linux, live, required):
    """Every row that an earlier capture observed is observed again."""
    cases = COLLECTOR["RENEWED"]
    require(linux.get("case_set") == "renewed", "Wrong consultation case set")
    require([(r["suite"], r["selector"]) for r in linux["runs"]]
            == [(suite, selector) for suite in cases for selector in cases[suite]],
            "Incomplete or duplicate consultation selectors")
    require(set(linux["binaries"]) == cases.keys()
            and all(re.fullmatch("[0-9a-f]{64}", sha) for sha in linux["binaries"].values()),
            "Wrong compiled suites")
    files = {str(COLLECTOR["TESTS"] / f"{suite}.rs") for suite in cases}
    rows = defaultdict(list)
    for run in linux["runs"]:
        source = COLLECTOR["binding"](run["suite"], run["selector"], cases)
        require(source == run["source"], "Wrong nested source or selector")
        files.add(source.split("#")[0])
        require(run["decision_lines"] and run["decision_lines"].keys() <= live,
                "Trace names an inactive consultation row")
        mode = COLLECTOR["renewal_mode"](run["suite"])
        if mode["linked"]:
            COLLECTOR["linked_lines"](run["decision_lines"])
        if mode["settled"]:
            COLLECTOR["settled_lines"](run["decision_lines"])
        if mode["revoked"]:
            COLLECTOR["revoked_lines"](run["decision_lines"], run["selector"])
        for row in run["decision_lines"]:
            rows[row].append(source)
    require(set(linux["sources"]) == files | RENEWED_CALLERS, "Wrong consultation source inventory")
    missing = required - rows.keys()
    require(not missing, "Not observed again: " + ", ".join(sorted(missing)))
    return dict(rows)


def replay(directory, linux, live):
    raw = (directory / "results.json").read_bytes()
    require(digest(raw) == linux["report_sha256"], "Wrong Linux capture")
    report = json.loads(raw, object_pairs_hook=unique)
    require(report.get("case_set") == linux.get("case_set"), "Wrong consultation case set")
    require(report["complete"] is True and "error" not in report and report["build_exit"] == 0
            and report["machine"] == "aarch64" and report["platform"].startswith("Linux-")
            and report["environment"]["RUST_LOG"] == COLLECTOR["TARGET"] + "=debug"
            and all(report[key] == linux[key] for key in ("commit", "inputs", "binaries", "platform")),
            "Incomplete or different Linux capture")
    require(set(report["build_logs"]) == {"cargo.jsonl", "cargo.stderr"}, "Wrong build logs")
    for name, sha in report["build_logs"].items():
        require(digest((directory / name).read_bytes()) == sha, "Wrong build log " + name)
    seen = set()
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
        case_set = linux.get("case_set")
        mode = (COLLECTOR["renewal_mode"](suite) if case_set == "renewed"
                else {name: case_set == name for name in ("linked", "settled", "revoked")})
        found = COLLECTOR["decisions"](data.decode(), selector, live, **mode, seen=seen)
        require(found == stored["decision_lines"], "Wrong decision attribution " + name)


def tested_digest(commit, path):
    require(re.fullmatch("[0-9a-f]{40}", commit), "Invalid revision")
    return digest(subprocess.check_output(["git", "show", commit + ":" + path], cwd=ROOT))


def sources_current(linux, historical=True):
    inputs = {key: linux["inputs"][key] for key in ("Cargo.lock", "orchestration/connect.yaml")}
    for path, sha in {**inputs, **linux["sources"]}.items():
        current = digest((ROOT / path).read_bytes())
        if current == sha:
            continue
        approval = REVIEWED_DRIFT.get((linux["commit"], path))
        allowed = path in ADDITIONAL_CALLERS or path in HISTORICAL_HANDOFF.get(linux["commit"], ())
        require(historical and allowed and approval
                and len(approval) == 3 and current == approval[0]
                and all(text.strip() for text in approval[1:])
                and tested_digest(linux["commit"], path) == sha,
                "Stale consultation binding " + path)


def cohort(report, additional, linked, settled, revoked):
    case_set, cases = COLLECTOR["cohort"](additional, linked, settled, revoked)
    require(report.get("case_set") == case_set, "Wrong consultation case set")
    return cases, {"linked": LINKED_CALLERS, "settled": SETTLED_CALLERS, "revoked": REVOKED_CALLERS,
                   "additional": ADDITIONAL_CALLERS, None: CALLERS}[case_set]


def supplemental_rows(linux, pending, *, additional=False, linked=False, settled=False,
                      revoked=False, historical=True, renewed=False):
    """Bind every decision to one exact compiled selector. Source paths are local."""
    cases, callers = cohort(linux, additional, linked, settled, revoked)
    expected = [(suite, selector) for suite in cases for selector in cases[suite]]
    require([(r["suite"], r["selector"]) for r in linux["runs"]] == expected,
            "Incomplete or duplicate consultation selectors")
    require(set(linux["binaries"]) == cases.keys()
            and all(re.fullmatch("[0-9a-f]{64}", sha) for sha in linux["binaries"].values()),
            "Wrong compiled suites")
    files = {str(COLLECTOR["TESTS"] / f"{suite}.rs") for suite in cases}
    additions = defaultdict(list)
    for run in linux["runs"]:
        source = COLLECTOR["binding"](run["suite"], run["selector"], cases)
        require(source == run["source"], "Wrong nested source or selector")
        files.add(source.split("#")[0])
        if linked:
            COLLECTOR["linked_lines"](run["decision_lines"])
            require(pending.intersection(run["decision_lines"]) == {COLLECTOR["PHYSICAL"]},
                    "Wrong linked handoff coverage")
        if settled:
            COLLECTOR["settled_lines"](run["decision_lines"])
            require(pending.intersection(run["decision_lines"]) == {COLLECTOR["ALONE"]},
                    "Wrong move settlement coverage")
        if revoked:
            COLLECTOR["revoked_lines"](run["decision_lines"], run["selector"])
            target = COLLECTOR["REVOKED_TARGET"][run["selector"]]
            require(pending.intersection(run["decision_lines"]) == {target},
                    "Wrong revoked handoff coverage")
        for row in run["decision_lines"]:
            if row in pending:
                additions[row].append(source)
    require(set(linux["sources"]) == files | callers, "Wrong consultation source inventory")
    if not renewed:
        sources_current(linux, historical=historical)
    return dict(additions)


def selection(report, cases):
    """The exact build and the three inputs that a capture records."""
    require(report["build"] == COLLECTOR["build_command"](cases, report.get("case_set") == "renewed"),
            "Wrong cargo selection")
    require(set(report["inputs"]) == {"Cargo.lock", "orchestration/connect.yaml",
                                      "docs/developer/connect-contract-master.html"}, "Wrong captured inputs")


def executables(directory, report, cases):
    # The executable path in each exact command must be the one built by Cargo,
    # including for nested tests whose source stem differs from the suite.
    binaries = {}
    for line in (directory / "cargo.jsonl").read_text().splitlines():
        event = json.loads(line)
        if event["reason"] != "compiler-artifact" or not event.get("executable"):
            continue
        target = event["target"]
        suite = target["name"]
        if suite in cases and "test" in target["kind"]:
            require(suite not in binaries and event["profile"]["test"] is True and
                    target["src_path"].endswith(f'/{COLLECTOR["TESTS"]}/{suite}.rs'),
                    "Wrong executable target " + suite)
            binaries[suite] = event["executable"]
    for run in report["runs"]:
        require(run["command"][0] == binaries.get(run["suite"]), "Wrong tested executable")


def candidate(directory, live, pending, *, additional=False, linked=False, settled=False, revoked=False):
    """Replay a complete capture before offering a redacted projection for review."""
    raw = (directory / "results.json").read_bytes()
    report = json.loads(raw, object_pairs_hook=unique)
    require(re.fullmatch("[0-9a-f]{40}", report["commit"]), "Invalid revision")
    cases, callers = cohort(report, additional, linked, settled, revoked)
    require(sorted(pending) == report["open"], "Different Open consultation rows")
    selection(report, cases)
    linux = {key: report[key] for key in ("commit", "inputs", "platform", "sources", "binaries")}
    # The guest collected exact test hashes in a clean checkout. Bind the
    # corresponding caller sources to that commit, even if HEAD has moved.
    require(not callers.intersection(report["sources"]), "Unexpected caller in collected tests")
    linux["sources"] = dict(report["sources"])
    for path in callers:
        linux["sources"][path] = tested_digest(report["commit"], path)
    if additional or linked or settled or revoked:
        linux["case_set"] = report["case_set"]
    linux["report_sha256"] = digest(raw)
    linux["runs"] = [{key: run[key] for key in ("suite", "selector", "source", "decision_lines", "sha256")}
                     for run in report["runs"]]
    additions = supplemental_rows(linux, pending, additional=additional, linked=linked,
                                  settled=settled, revoked=revoked, historical=False)
    for path, sha in {**report["inputs"], **report["sources"]}.items():
        require(tested_digest(report["commit"], path) == sha, "Wrong tested source " + path)
    require(additions and additions == report["review_candidates"] and
            sorted(pending - additions.keys()) == report["unobserved"], "Wrong candidate mapping")
    replay(directory, linux, live)
    executables(directory, report, cases)
    return {"rows": additions, "linux": linux}


def observed_on_linux(proof):
    """The rows whose earlier evidence is a Linux ARM64 capture."""
    extra = [proof["supplement"], *proof["additional"], *(proof[k] for k in ("linked", "settled", "revoked"))]
    return OBSERVED.union(*(item["rows"] for item in extra))


def renewal(directory, proof, live):
    """Replay a complete renewed capture before offering it for review."""
    raw = (directory / "results.json").read_bytes()
    report = json.loads(raw, object_pairs_hook=unique)
    require(re.fullmatch("[0-9a-f]{40}", report["commit"]), "Invalid revision")
    require(report.get("case_set") == "renewed", "Wrong consultation case set")
    selection(report, COLLECTOR["RENEWED"])
    linux = {key: report[key] for key in ("case_set", "commit", "inputs", "platform", "sources", "binaries")}
    linux["trees"] = trees(report["commit"])
    linux["sources"] = {**report["sources"], **{path: tested_digest(report["commit"], path) for path in RENEWED_CALLERS}}
    linux["report_sha256"] = digest(raw)
    linux["runs"] = [{key: run[key] for key in ("suite", "selector", "source", "decision_lines", "sha256")}
                     for run in report["runs"]]
    for path, sha in {**report["inputs"], **report["sources"]}.items():
        require(tested_digest(report["commit"], path) == sha, "Wrong tested source " + path)
    rows = renewed_rows(linux, live, observed_on_linux(proof))
    sources_current(linux, historical=False)
    product_current(linux)
    replay(directory, linux, live)
    executables(directory, report, COLLECTOR["RENEWED"])
    return {"rows": rows, "linux": linux}


def verify(proof, live, directory=None):
    # A reviewed run of every case on the present sources. The earlier
    # receipts keep their pinned content and lose their claim to be current.
    renewed = proof.get("renewed")
    require((renewed is None) == (RENEWED_PIN is None), "Missing or unreviewed renewed receipt")
    if renewed is not None:
        require(fingerprint(renewed) == RENEWED_PIN, "Changed or unreviewed renewed receipt")
        require(renewed_rows(renewed["linux"], live, observed_on_linux(proof)) == renewed["rows"],
                "Wrong renewed coverage")
        sources_current(renewed["linux"], historical=False)
        product_current(renewed["linux"])
    rows, linux = proof["rows"], proof["linux"]
    history = {k: v for k, v in rows.items() if k not in OBSERVED}
    require(fingerprint(history) == HISTORICAL, "Changed historical rows or unobserved rule")
    require(fingerprint(linux) == LINUX, "Changed reviewed Linux receipt")
    require(rows.keys() == history.keys() | OBSERVED and rows.keys() <= live,
            "Missing or retired consultation row")
    if renewed is None:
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
    extra_receipts = proof.get("additional", [])
    require(isinstance(extra_receipts, list) and len(extra_receipts) == len(ADDITIONAL_PINS),
            "Missing or unreviewed additional receipt")
    reviewed = [(proof.get("supplement"), SUPPLEMENT, None)]
    reviewed.extend((item, pin, "additional") for item, pin in zip(extra_receipts, ADDITIONAL_PINS, strict=True))
    for name, pin in (("linked", LINKED_PIN), ("settled", SETTLED_PIN), ("revoked", REVOKED_PIN)):
        require((name in proof) == (pin is not None), f"Missing or unreviewed {name} receipt")
        if pin is not None:
            reviewed.append((proof[name], pin, name))
    for supplement, pin, case_set in reviewed:
        require(fingerprint(supplement) == pin, "Changed or unreviewed supplement")
        extra = supplement["linux"]
        additions = supplemental_rows(extra, live - rows.keys(), additional=case_set == "additional",
                                      linked=case_set == "linked", settled=case_set == "settled",
                                      revoked=case_set == "revoked", renewed=renewed is not None)
        require(additions and additions == supplement["rows"], "Wrong supplemental coverage")
        require(all(run["decision_lines"].keys() <= live for run in extra["runs"]),
                "Trace names an inactive consultation row")
        require(all(extra["report_sha256"] != other["report_sha256"] for other in receipts),
                "Duplicate Linux capture")
        rows = {**rows, **additions}
        commits.update(dict.fromkeys(additions, extra["commit"]))
        receipts.append(extra)
    if renewed is not None:
        extra = renewed["linux"]
        require(all(extra["report_sha256"] != other["report_sha256"] for other in receipts), "Duplicate Linux capture")
        rows = {**rows, **renewed["rows"]}
        commits.update(dict.fromkeys(renewed["rows"], extra["commit"]))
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
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--revoked", action="store_true", help="Review both revoked handoffs")
    group.add_argument("--settled", action="store_true", help="Review the separate pending move at return")
    group.add_argument("--linked", action="store_true", help="Review the separate signed linked handoff")
    group.add_argument("--additional", action="store_true", help="Review the separate follow-up case set")
    group.add_argument("--renew", action="store_true", help="Review a run of every case on one revision")
    args = parser.parse_args()
    if (args.renew or args.additional or args.linked or args.settled or args.revoked) and not args.review:
        parser.error("Case selection requires --review DIR. --log-dir identifies pinned receipts by digest.")
    model = json.loads((ROOT / "orchestration/connect.yaml").read_text())
    retired = json.loads((ROOT / "orchestration/superseded-v2-rows.json").read_text())
    live = {r["id"] for r in model["transitions"] if "Session.consultation" in {*r["from"], *r["assign"]}}
    live -= set(retired["history_only"]) | {r["id"] for r in retired["rows"]}
    if args.renew:
        # The present receipts may be out of date. That is why this run exists.
        print(json.dumps(renewal(args.review, json.loads(PROOF.read_text()), live), indent=2, sort_keys=True))
        raise SystemExit(0)
    rows, observed = bindings(live, args.log_dir)
    if args.review:
        proposal = candidate(args.review, live, live - rows.keys(), additional=args.additional,
                             linked=args.linked, settled=args.settled, revoked=args.revoked)
        print(json.dumps(proposal, indent=2, sort_keys=True))
        raise SystemExit(0)
    mode = "Replayed exported logs" if args.log_dir else "Checked pinned links only"
    print(f"{mode}. {len(observed)} Linux additions, {len(live - rows.keys())} still open. Execution only.")
