"""Audit YAML-067's library branch separately from the signed TX-010 admission.

By default compare reviewed named Rust ingress, live chart, validation index and
server receipts. To also replay the historical evidence, pass --runtime-log
runtime-2aa2.log and --server-log-dir consultation-proof-e4pgwqqp together.
Neither a static inventory nor library tests qualify an unobserved server row.
"""

import argparse
import csv
import json
from pathlib import Path
import re
import runpy

ROOT = Path(__file__).resolve().parents[1]
checker = runpy.run_path(str(ROOT / "scripts/check-consultation-proof.py"))
require, digest = checker["require"], checker["digest"]
REGION = "Session.consultation"
DIRECT = "ORCH-CONSULT/session.consult"
DURABLE = "ORCH-CONSULT/session.consult-durable"
RESERVED = "ORCH-CONSULT/consult.reserved"
CANCELLED = "ORCH-CONSULT/cancel-reserving"
WITHDRAWN = "ORCH-CONSULT/withdrawn-reserving"
# The server orders the other command by the conversation's write lock, so
# these two rules are exercised in the library only.
LIBRARY = {"YAML-067": DIRECT, "YAML-187": CANCELLED, "YAML-193": WITHDRAWN}
GUARDS = ["currentAuthority", "currentRevision", "privateScope", "finiteCapacity"]
PREPARE = "adapter.preparePrivateLeg"
RULES = {
    "YAML-067": (DIRECT, "session.consult", "public", GUARDS, "preparing", PREPARE),
    "YAML-181": (DURABLE, "session.consult:durable", "public", GUARDS, "reserving",
                 "journal.reserveConsultation"),
    "YAML-182": (RESERVED, "consult.reserved", "reserving", ["correlated", "appliedWitness"],
                 "preparing", PREPARE),
}

# Reviewed named sites, including test references. Guard changes to the enclosing
# code too, since a new caller could keep the same tokens or move a cfg boundary.
# This is not a claim of absence for generated code or arbitrary dynamic dispatch.
SITES = {
    "service/src/canonical_consultation/live.rs": "509ac4e1ebaa8b574d72b5f1235e578fa99fb9c9ff32b518776c433e2ad01c1a",
    "service/src/canonical_transitions.rs": "b73c2cc68810d39879dbf18d9d2b5e152049ce5940e0517baff5baf1a1fc5cc7",
    "service/src/peer_authority.rs": "78d15d69914e1664a7c895755d1d9c6f99b027b009bc1585effe3f3e0bd510dc",
    "service/src/session_runtime/effect_entry.rs": "d0dcc8a3b156e70689264717e3f74a3830a9493f13d710ff5e98bdf0ac34be6e",
    "session-runtime/src/session/consultation.rs": "782babce23c7b895e71f651330d64a7c756f20342ef708055a29f67661ece88c",
    "session-runtime/src/session/consultation/tests.rs": "08a2559de6e0bb2c9cb74e1c72f123eb00383ffabb87c478c95e7eb95bbe318b",
    "store/src/transitions/handoff_control/chart.rs": "fd3885952129038a466c9d262aaa8f4b43e9c16e768712097e3fe6da2a5ab616",
    # The Store standing.rs use is inside #[cfg(test)].
    "store/src/transitions/private_execution/standing.rs": "4de43fdd8ada386c5370d3acd992ad6276ba50446ed9255cacd4dc6d78644779",
}
# Every place where the service tells a live Session that somebody's rights
# changed. A new one needs the answer to one question: which lock keeps it out
# while a consultation is being saved? None of these counts a test.
TELLS = re.compile(r"\.(revoke_membership|fence_membership|finish_membership|withdraw|withdraw_before|replay_withdrawal)\(")
JOURNAL = "service/src/session_runtime/membership_journal"
TOLD = {
    "service/src/canonical_media/owner_program/credential.rs": 1,
    "service/src/canonical_media/owner_program/pair.rs": 1,
    "service/src/canonical_native_dtmf.rs": 1,
    JOURNAL + ".rs": 8,
    # With a space for "_": the runner takes a bare name that is also a test program's for that program.
    **{f"{JOURNAL}/{name.replace(' ', '_')}.rs": count for name, count in {
        "consultation": 1, "host": 1, "races": 4, "receipt": 2, "recovery": 3, "replacement": 1,
        "routed call": 1, "topology": 5, "withdrawal": 6}.items()},
}
TOKEN = re.compile(rb"\b(?:begin_consultation|SessionConsultDurable|SessionConsult)\b")
RUNTIME = "2aa20eb2d7135c4d677cada100e082472986cfef"
LOG_SHA = "fb597db1b7f2a8752f8016550cc21ab4a80409706ec4f5000554c72385f79ee4"
SELECTORS = (
    "yaml_67_a_consultation_that_is_not_recorded_prepares_at_once",
    "yaml_181_a_consultation_needs_three_present_people_and_a_free_device",
)


def read_json(path):
    return json.loads((ROOT / path).read_text(), object_pairs_hook=checker["unique"])


def library_only(root=ROOT):
    """The commit whose reviewed run lets the library rules leave Open, or None.

    The signed service always asks for the saved form, so only a direct user of
    the Rust library reaches YAML-067. The conversation's write lock orders a
    cancel (YAML-187) and a lost right (YAML-193) before or after the whole
    save. That is said once a complete reviewed run on the present sources,
    with the tests of that order in it, never observed one of these rules, and
    only while the reviewed callers and locks are the only ones.
    """
    proof = read_json("docs/developer/connect-consultation-server-proof.json")
    if "renewed" not in proof:
        return None
    check_sources(root)
    check_server(proof, proof["renewed"]["rows"])
    return proof["renewed"]["linux"]["commit"]


def check_rules(transitions, retired, index, direct="Open"):
    active = [r for r in transitions if r["id"] not in retired]
    for code, (key, trigger, state, guards, target, effect) in RULES.items():
        candidates = [r for r in active if r["on"] == trigger and state in r["from"].get(REGION, [])]
        require(len(candidates) == 1 and sum(r["id"] == key for r in active) == 1,
                code + ": absent or competing decision")
        rule = candidates[0]
        expected = {"id": key, "family": "ORCH-CONSULT", "on": trigger, "from": {REGION: [state]},
                    "guards": guards, "assign": {REGION: target}, "emit": [effect], "proof": "COS-T02"}
        require({k: rule[k] for k in expected} == expected and
                "contracts/private-consultation.md" in rule["contract_paths"], code + ": chart drift")
        matches = [r for r in index if r["code"] == code or r["original"] == key]
        require(len(matches) == 1, code + ": ambiguous validation index")
        row = matches[0]
        links = json.loads(row["relationships"], object_pairs_hook=checker["unique"])
        require(row["code"] == code and row["original"] == key and row["title"] == trigger
                and row["status"] == (direct if key == DIRECT else "Scope")
                and links["Transaction scope"] == ["TX-010"] and links["Proof"] == ["COS-T02"]
                and "SDK-011" in links["SDK scope"]
                and (key == RESERVED or links["UCTP scope"] == ["WIRE-058"]), code + ": review index")
    for code, key in LIBRARY.items():
        require(sum(r["id"] == key for r in active) == 1, code + ": absent rule")
        require([r["status"] for r in index if r["code"] == code or r["original"] == key] == [direct],
                code + ": review index")
    return {r["id"] for r in active if REGION in {*r["from"], *r["assign"]}}


def check_dispatch(root):
    def source(path):
        return " ".join((root / ("crates/connect-" + path)).read_text().split())

    service = source("service/src/canonical_consultation/live.rs")
    require("s.begin_consultation(Consult { original: id, remote, agent, consultant, "
            "revision: turn.revision, deadline, durable: true," in service
            and "(ConsultationCommand::Consult { .. }, ConsultationRecord::Kept) => Report::Reserved," in service,
            "Signed consultation must request durable admission and report reservation")
    require('select( Floor::Public, Event::SessionConsultDurable, g, &["journal.reserveConsultation"], )?;'
            in source("store/src/transitions/handoff_control/chart.rs"), "Store must reserve the consultation")
    runtime = source("session-runtime/src/session/consultation.rs")
    require("let event = if consult.durable { Event::SessionConsultDurable } else { Event::SessionConsult };" in runtime
            and "let done = new.run(State::default(), event, guards)?;" in runtime
            and "Report::Reserved => self.run(plain, Event::ConsultReserved, applied(true))," in runtime,
            "Review Rust dispatch and reservation witness")
    # A consultation holds the conversation from before its checks until the
    # Session was told. So does a change of rights, in its own writer job.
    admission = source("store/src/transitions/admission.rs")
    require("vec![AuthorityScope::identity(owner, AuthorityMode::Write)?]; if let Some(cid) = cid { "
            "result.push(AuthorityScope::conversation(cid, AuthorityMode::Write)?);" in admission
            and "scopes(owner, Some(&request.conversation_id)) }" in admission,
            "Review the locks of a consultation admission")
    require("controls.publish(self.update); drop(controls); if let Some(session) = &self.session { session.kept(); } "
            "Ok(())" in source("store/src/runtime_membership/topology/attempts/control.rs"),
            "Review when the Session hears of a saved consultation")
    require("self.hold_session_mode(cid, wait, &[], AuthorityMode::Write)" in source("store/src/session_admission.rs"),
            "Review the locks of a Session command")
    require("tx.guard_session_commit(move || { let authorized = current();" in source(
                "service/src/session_runtime/membership_journal/receipt.rs")
            and "for job in ready { if let Some(ticket) = job.issuance { ticket.store(true, Ordering::Release); } "
                "let cost = if lone { begin_cost + job.cost + commit_cost } else { job.cost }; "
                "(job.reply)(Ok((cost, group)));" in source("durable/src/worker_commit.rs"),
            "Review how long a saved change keeps its locks")
    service = root / "crates/connect-service/src"
    told = {"service/src/" + path.relative_to(service).as_posix(): count for path in service.rglob("*.rs")
            if "test" not in path.stem and "tests" not in path.parts
            and (count := len(TELLS.findall(path.read_text())))}
    changed = sorted(p for p in told.keys() | TOLD.keys() if told.get(p) != TOLD.get(p))
    require(not changed, "Review which lock orders this loss of a right: " + ", ".join(changed))


def check_sources(root):
    check_dispatch(root)
    sites = {}
    for crate in ("server", "service", "store", "session-runtime", "orchestration"):
        base = root / "crates" / ("connect-" + crate)
        require((base / "src").is_dir(), "Missing source for " + crate)
        for path in (base / "src").rglob("*.rs"):
            data = path.read_bytes()
            if TOKEN.search(data):
                sites[crate + "/" + path.relative_to(base).as_posix()] = digest(data)
    changed = sorted(p for p in sites.keys() | SITES.keys() if sites.get(p) != SITES.get(p))
    require(not changed, "Review typed consultation admission changes: " + ", ".join(changed))


def check_runtime(data):
    require(digest(data) == LOG_SHA, "Wrong Linux runtime capture")
    lines = data.decode().splitlines()
    require(lines[3:5] == ["Linux aarch64", RUNTIME] and
            "debug/deps/connect_session_runtime-" in lines[7] and lines[9] == "running 383 tests"
            and lines[394].startswith("test result: ok. 383 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;"),
            "Wrong Linux library run")
    for name in SELECTORS:
        require(lines[10:394].count("test session::consultation::tests::" + name + " ... ok") == 1,
                "Missing exact library selector " + name)
    sources = ["crates/connect-" + p for p in SITES if p.startswith("session-runtime/")]
    for path in ["orchestration/connect.yaml", *sources]:
        require(checker["tested_digest"](RUNTIME, path) == digest((ROOT / path).read_bytes()),
                "Library evidence drift: " + path)


def check_server(proof, rows):
    require(not rows.keys() & set(LIBRARY.values()) and {DURABLE, RESERVED} <= rows.keys(), "Review server attribution")
    receipts = [proof, proof["supplement"], *proof["additional"], proof["linked"], proof["settled"], proof["revoked"]]
    if "renewed" in proof:
        receipts.append(proof["renewed"])
    require(not any(run["decision_lines"].keys() & set(LIBRARY.values()) for r in receipts for run in r["linux"]["runs"]),
            "Library rule observed on server, review applicability")
    run, = proof["settled"]["linux"]["runs"]
    lines = run["decision_lines"]
    require(lines[DURABLE] == [9] and lines[RESERVED] == [10] and lines["ORCH-CONSULT/consult.prepared"] == [12],
            "Missing ordered signed reservation witness")


def audit(runtime_log=None, server_log_dir=None):
    require((runtime_log is None) == (server_log_dir is None), "Supply both raw captures or neither")
    contract = " ".join((ROOT / "contracts/connect-operations.md").read_text().split())
    require("Commit local changes, receipts, audience and intended effects together before dispatch." in contract
            and "CanonicalHandler now routes session.consult, session.handoff and connection.replace through the "
                "existing durable transition admission path" in (ROOT / "docs/connect-gate-6-implementation.html").read_text(),
            "Review durable admission authority")
    check_sources(ROOT)
    superseded = read_json("orchestration/superseded-v2-rows.json")
    retired = set(superseded["history_only"]) | {r["id"] for r in superseded["rows"]}
    csv.field_size_limit(32 * 1024 * 1024)
    commit = library_only()
    with (ROOT / "docs/developer/connect-top-down-validation.csv").open(newline="") as f:
        live = check_rules(read_json("orchestration/connect.yaml")["transitions"], retired, list(csv.DictReader(f)),
                           "Boundary" if commit else "Open")
    proof = read_json("docs/developer/connect-consultation-server-proof.json")
    if runtime_log is not None:
        check_runtime(runtime_log.read_bytes())
        require(digest((server_log_dir / "results.json").read_bytes()) == proof["settled"]["linux"]["report_sha256"],
                "Expected the signed pending-move capture")
    rows, _ = checker["verify"](proof, live, server_log_dir)
    check_server(proof, rows)
    print("TX-010: signed admission uses YAML-181 then YAML-182. "
          + ", ".join(LIBRARY) + (" are library only." if commit else " remain Open."))
    if runtime_log is not None:
        print("Verified historical captures: two Rust library selectors at", RUNTIME,
              "and signed pending move at", proof["settled"]["linux"]["commit"])
    else:
        print("Reviewed source and pinned receipts only. Raw captures not replayed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-log", type=Path)
    parser.add_argument("--server-log-dir", type=Path)
    args = parser.parse_args()
    audit(args.runtime_log, args.server_log_dir)
