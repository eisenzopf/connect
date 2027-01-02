#!/usr/bin/env python3
"""Collect Linux aarch64 server consultation traces for independent review.

After scripts/prepare-dependencies.sh, run python3 scripts/collect-consultation-proof.py
in a clean checkout. Use --additional for the separate follow-up selectors,
--linked for signed handoff and replay, or --settled for a pending device move
at the end of a private consultation. Use --revoked for both signed handoffs
whose incoming credential is revoked after physical publication.
Use --renew once on a frozen revision whose sources differ from the reviewed
receipts. It runs all of these sets again from one build, open rules or not.
Exit 0 means the selected tests produced attributable traces. Unobserved rules
stay open. Collection never edits the proof list or master index.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
TESTS = Path("crates/connect-server/tests")
MASTER = Path("docs/developer/connect-contract-master.html")
MODEL = Path("orchestration/connect.yaml")
TARGET = "connect_service::canonical_consultation"
# Only tests which install a tracing subscriber in their own process. Each
# selector maps directly to the source file#function used by the proof list.
CASES = {
    "behaviour_consultation_answer": [
        "a_cancelled_consultation_takes_nobody",
        "a_consultation_cancelled_after_the_claim_switches_nobody",
        "a_revoked_agent_invites_nobody",
        "an_agent_revoked_after_the_claim_switches_nobody",
        "a_person_revoked_after_the_claim_is_not_switched_in",
        "nobody_joins_after_the_deadline",
        "somebody_who_was_removed_and_added_again_is_not_the_one_who_was_asked",
    ],
    "behaviour_consultation_leaving": [
        "a_revocation_is_not_held_up_by_a_waiting_consultation",
        "a_waiting_consultation_that_is_cancelled_gives_the_call_back",
        "a_consultation_that_waited_too_long_ends_as_not_in_time",
        "a_caller_revoked_during_the_shut_off_gets_nothing_back",
        "a_caller_revoked_as_the_call_comes_back_hears_no_more",
        "the_session_ends_when_the_shut_off_is_never_confirmed",
    ],
    "behaviour_private_consultation": [
        "two_ordinary_callers_consult_return_and_hand_off_without_leaking_private_audio",
        "private_switch_faults::a_refused_switch_ends_as_failed_and_the_next_request_works",
        "private_switch_faults::an_unproven_switch_is_never_given_a_result_and_the_call_can_still_end",
        "private_switch_faults::a_refused_reservation_releases_the_original",
        "private_switch_faults::an_abandoned_reservation_is_proved_absent_on_rollback",
        "private_switch_faults::an_abandoned_reservation_is_settled_when_the_commit_arrives",
        "private_switch_faults::a_hold_that_cannot_be_lifted_ends_the_session",
        "private_switch_faults::an_unpublished_handoff_loses_its_consulted_device",
        "private_switch_faults::an_unsubmitted_return_loses_its_consulted_device",
    ],
    "behaviour_consult_after_handoff": [
        "ask_return_ask_and_hand_over_after_a_consulted_handoff",
        "a_consultation_that_cannot_start_ends_as_failed_with_a_reason",
    ],
}


# This cohort is deliberately separate. A pass from the first capture may
# never be substituted for a missing test in this one (or vice versa).
ADDITIONAL = {
    "behaviour_consultation_reservation": [
        "reservation_loss::remote_loss_abandons_a_reservation_before_commit",
        "reservation_loss::remote_loss_abandons_a_reservation_before_rollback",
    ],
    "behaviour_return_after_departure": [
        "a_return_admitted_before_the_agents_device_ends_leaves_the_caller_alone",
        "private_switch_report_after_consultant_departure",
        "restore_report_after_consultant_departure",
        "restore_report_after_both_departures",
    ],
}
LINKED = {
    "behaviour_linked_handoff": ["a_heard_private_consultation_transfers_the_same_call"],
}
SETTLED = {
    "behaviour_move_settled": [
        "a_departing_agent_with_a_pending_move_leaves_the_caller_alone_after_return",
    ],
}
GONE = "signed_handoff_credential_revocation_at_cut_with_the_caller_gone"
PRESENT = "signed_handoff_credential_revocation_at_cut_with_the_caller_present"
REVOKED = {"behaviour_handoff_revocation": [GONE, PRESENT]}
# The caller's separate departure must be decided before the incoming
# credential is revoked. A publication, refusal or sibling is never equivalent.
FENCED = "ORCH-CONSULT/remote-fenced"
REVOKED_TARGET = {
    GONE: "ORCH-CONSULT/handoff-revoked-at-cut",
    PRESENT: "ORCH-CONSULT/handoff-revoked-at-cut-remote-live",
}
# Only the second admission is new coverage. Its co-observed durable admission,
# setup and publication must belong to the same consultation in this run.
PHYSICAL = "ORCH-HANDOFF/begin-linked-ephemeral-heard"
DURABLE = "ORCH-HANDOFF/begin-linked-heard"
PUBLISHED = "ORCH-CONSULT/handoff-published"
LINKED_SETUP = (
    "ORCH-CONSULT/session.consult-durable", "ORCH-CONSULT/consult.reserved",
    "ORCH-CONSULT/consult.prepared", "ORCH-CONSULT/applied-parties-present",
)
LINKED_ROWS = {*LINKED_SETUP, DURABLE, PHYSICAL, PUBLISHED}
# The Session keeps a public consultation after return only when the agent
# still has a move in progress. A return directly to an alone remote, or an
# unrelated later consultation, cannot qualify the move settlement.
ALONE = "ORCH-CONSULT/move-settled-remote-alone"
SETTLED_ROWS = (*LINKED_SETUP, "ORCH-RETURN/begin", "ORCH-RETURN/restored-with-agent", ALONE)
MODULES = {
    ("behaviour_private_consultation", "private_switch_faults"): "behaviour/private_switch_faults.rs",
    ("behaviour_consultation_reservation", "reservation_loss"): "behaviour/reservation_loss.rs",
    ("behaviour_reservation_order", "reservation_order"): "behaviour/reservation_order.rs",
    ("behaviour_reservation_order", "reservation_overtaken"): "behaviour/reservation_overtaken.rs",
}
# The conversation's write lock orders every other command before or after the
# save of a consultation. Only a renewed capture has these tests.
ORDERED = {
    "behaviour_reservation_order": [
        "reservation_order::a_cancel_sent_while_a_consultation_is_saved_ends_it_after_the_save",
        "reservation_order::a_cancel_sent_while_a_consultation_is_saved_finds_nothing_when_the_save_fails",
        "reservation_order::a_removal_sent_while_a_consultation_is_saved_ends_it_after_the_save",
        "reservation_order::a_removal_sent_while_a_consultation_is_saved_stands_when_the_save_fails",
        "reservation_overtaken::a_cancel_waits_until_the_session_hears_of_the_saved_consultation",
        "reservation_overtaken::a_lost_right_keeps_its_locks_when_its_client_is_gone",
        "reservation_overtaken::no_consultation_starts_before_the_session_hears_of_a_lost_right",
    ],
}


RENEWED = {**CASES, **ADDITIONAL, **LINKED, **SETTLED, **REVOKED, **ORDERED}


def renewal_mode(suite):
    """The exact order demanded of a test stays the one of its own set."""
    return {"linked": suite in LINKED, "settled": suite in SETTLED, "revoked": suite in REVOKED}


def binding(suite, selector, cases=CASES):
    """Bind the qualified libtest selector to its exact Rust module and function."""
    root = TESTS / f"{suite}.rs"
    path = root
    module, _, function = selector.rpartition("::")
    if (not re.fullmatch("[a-z0-9_]+", function)
            or selector not in cases.get(suite, ())):
        raise ValueError("Unknown consultation selector " + selector)
    if module:
        if (suite, module) not in MODULES:
            raise ValueError("Unknown consultation module " + module)
        path = TESTS / MODULES[suite, module]
        declaration = f'#[path = "{path.relative_to(TESTS)}"]\nmod {module};'
        if (ROOT / root).read_text().count(declaration) != 1:
            raise ValueError("Missing exact consultation module " + module)
    if (ROOT / path).read_text().count(f"\nasync fn {function}() {{") != 1:
        raise ValueError("Missing exact consultation function " + function)
    return f"{path}#{function}"


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def revision():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()

    if git("status", "--porcelain", "--untracked-files=all"):
        raise ValueError("A clean checkout is required")
    return git("rev-parse", "HEAD")


def rules(require_open=True):
    model = json.loads((ROOT / MODEL).read_text())
    index = json.loads((ROOT / MASTER).read_text().split('id="data">', 1)[1].split("</script>", 1)[0])
    consultation = {row["id"] for row in model["transitions"]
                    if "Session.consultation" in {*row["from"], *row["assign"]}}
    live = {row["id"] for row in index["rows"] if row["kind"] == "YAML v3"} & consultation
    pending = {row["id"] for row in index["rows"] if row["status"] == "Open"} & live
    if model["model_version"] != 3 or (require_open and not pending):
        raise ValueError("Expected Open consultation rules in the v3 master")
    return live, pending


def artifacts(output, cases=CASES):
    binaries = {}
    for line in output.splitlines():
        event = json.loads(line)
        if event["reason"] != "compiler-artifact" or not event.get("executable"):
            continue
        target = event["target"]
        suite = target["name"]
        if suite not in cases or "test" not in target["kind"]:
            continue
        source = ROOT / TESTS / f"{suite}.rs"
        if (suite in binaries or not event["profile"]["test"]
                or Path(target["src_path"]).resolve() != source):
            raise ValueError(f"Ambiguous or wrong test artifact for {suite}")
        binaries[suite] = Path(event["executable"]).resolve(strict=True)
    if missing := cases.keys() - binaries.keys():
        raise ValueError(f"Missing test suites: {sorted(missing)}")
    return binaries


def build_command(cases, renewed=False):
    """A renewed run also stops the server between a save and its answer."""
    build = ["cargo", "test", "--locked", "-p", "connect-server", "--features",
             "test-support,fault-injection" if renewed else "test-support", "--no-run", "--message-format=json"]
    for suite in cases:
        build.extend(["--test", suite])
    return build


def exact_order(found, expected):
    if (found.keys() != set(expected)
            or any(not isinstance(lines, list) or len(lines) != 1
                   or type(lines[0]) is not int or lines[0] < 1 for lines in found.values())
            or len({lines[0] for lines in found.values()}) != len(expected)):
        return ()
    return tuple(sorted(found, key=lambda row: found[row][0]))


def linked_lines(found):
    """The two admission observations can race, but both precede publication."""
    order = exact_order(found, LINKED_ROWS)
    if order[:len(LINKED_SETUP)] != LINKED_SETUP or order[-1] != PUBLISHED:
        raise ValueError("Expected one linked consultation and two admissions before publication")


def settled_lines(found):
    if exact_order(found, SETTLED_ROWS) != SETTLED_ROWS:
        raise ValueError("Expected one restoration with agent before move settlement")


def revoked_lines(found, selector):
    """Only observation order of the two admissions can vary."""
    if selector not in REVOKED_TARGET:
        raise ValueError("Unknown revocation selector")
    tail = ((FENCED,) if selector == GONE else ()) + (REVOKED_TARGET[selector],)
    expected = (*LINKED_SETUP, DURABLE, PHYSICAL, *tail)
    order = exact_order(found, expected)
    if order[:len(LINKED_SETUP)] != LINKED_SETUP or order[-len(tail):] != tail:
        raise ValueError("Wrong handoff revocation sequence for " + selector)


def decisions(raw, selector, live, *, linked=False, settled=False, revoked=False, seen=None):
    """Accept the named libtest success block only, never a test name or fixture dump."""
    if sum((linked, settled, revoked)) > 1:
        raise ValueError("Mixed consultation case sets")
    lines = re.sub(r"\x1b\[[0-9;]*m", "", raw).splitlines()
    header = f"---- {selector} stdout ----"
    results = [line for line in lines if line.startswith("test result:")]
    if any(re.match(r"\s*\[?skip(?:ped|ping)?\b", line, re.I) for line in lines):
        raise ValueError("Test reported a skip")
    if ([line for line in lines if line.startswith("running ")] != ["running 1 test"]
            or [line for line in lines if line.startswith("test ") and " ... " in line]
            != [f"test {selector} ... ok"]
            or [line for line in lines if line.endswith(" stdout ----")] != [header]
            or len(results) != 1 or not re.fullmatch(
                r"test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; \d+ filtered out; finished in [\d.]+s",
                results[0])):
        raise ValueError("Expected one exact passing libtest case with captured output")
    # --show-output prints two "successes:" headings. The second one
    # introduces the list of passing names, outside the captured stdout.
    sections = [i for i, line in enumerate(lines) if line == "successes:"]
    start, result = lines.index(header), lines.index(results[0])
    if (len(sections) != 2 or not sections[0] < start < sections[1] < result
            or [line for line in lines[sections[1] + 1:result] if line] != [f"    {selector}"]):
        raise ValueError("Expected libtest output and exact success footer")
    end = sections[1]
    found = {}
    originals = set()
    trace = re.compile(
        rf"(?:\d{{4}}-\S+\s+)?DEBUG\s+{re.escape(TARGET)}:\s+The Session decided\s+"
        r'original=(\S+)\s+row="([^"]+)"\s+asked=(true|false)\s*')
    for number, line in enumerate(lines, 1):
        if "The Session decided" not in line:
            continue
        match = trace.fullmatch(line)
        if (not start < number - 1 < end
                or not match or match[2] not in live):
            raise ValueError(f"Unexpected server decision on line {number}")
        original, row, asked = match.groups()
        if (linked or settled or revoked) and asked != "false":
            raise ValueError("Unexpected request during consultation")
        originals.add(original)
        found.setdefault(row, []).append(number)
    if (linked or settled or revoked) and len(originals) != 1:
        raise ValueError("Expected one consultation original")
    if linked:
        linked_lines(found)
    if settled:
        settled_lines(found)
    if revoked:
        revoked_lines(found, selector)
        # Raw consultation identifiers remain private. Do not export them
        # to the evidence projection, even as a digest.
        if seen is not None:
            if seen.intersection(originals):
                raise ValueError("Reused consultation original across revocation cases")
            seen.update(originals)
    if not found:
        raise ValueError("No server decisions in test output")
    return found


def cohort(additional=False, linked=False, settled=False, revoked=False, renew=False):
    if sum((additional, linked, settled, revoked, renew)) > 1:
        raise ValueError("Mixed consultation case sets")
    if renew:
        return "renewed", RENEWED
    if revoked:
        return "revoked", REVOKED
    if settled:
        return "settled", SETTLED
    if linked:
        return "linked", LINKED
    return ("additional", ADDITIONAL) if additional else (None, CASES)


def collect(directory, report, additional=False, *, linked=False, settled=False, revoked=False, renew=False):
    case_set, cases = cohort(additional, linked, settled, revoked, renew)
    if case_set:
        report["case_set"] = case_set
    commit = report["commit"] = revision()
    live, pending = rules(require_open=not renew)
    if linked and pending.intersection(LINKED_ROWS) != {PHYSICAL}:
        raise ValueError("Expected only the linked physical admission open in this case")
    if settled and pending.intersection(SETTLED_ROWS) != {ALONE}:
        raise ValueError("Expected only move settlement open in this case")
    if revoked:
        targets = set(REVOKED_TARGET.values())
        if pending.intersection({*LINKED_SETUP, DURABLE, PHYSICAL, FENCED, *targets}) != targets:
            raise ValueError("Expected both revoked-at-cut decisions open in this case set")
    report["open"] = sorted(pending)
    report["inputs"] = {str(p): sha(ROOT / p) for p in (MASTER, MODEL, Path("Cargo.lock"))}
    sources = {TESTS / f"{suite}.rs" for suite in cases}
    sources.update(Path(binding(suite, selector, cases).split("#")[0])
                   for suite in cases for selector in cases[suite])
    report["sources"] = {str(path): sha(ROOT / path) for path in sorted(sources)}
    env = {**os.environ, "RUST_LOG": TARGET + "=debug"}
    env.pop("RUST_TEST_NOCAPTURE", None)
    report["environment"] = {k: env.get(k) for k in (
        "RUST_LOG", "RUST_MIN_STACK", "CARGO_NET_OFFLINE", "CARGO_PROFILE_DEV_DEBUG", "CARGO_PROFILE_TEST_DEBUG")}
    build = report["build"] = build_command(cases, renew)
    with (directory / "cargo.jsonl").open("wb") as out, (directory / "cargo.stderr").open("wb") as err:
        status = subprocess.run(build, cwd=ROOT, env=env, stdout=out, stderr=err).returncode
    report["build_exit"] = status
    report["build_logs"] = {p: sha(directory / p) for p in ("cargo.jsonl", "cargo.stderr")}
    if status:
        raise ValueError("Cargo failed, see cargo.stderr and cargo.jsonl")
    binaries = artifacts((directory / "cargo.jsonl").read_text(), cases)
    hashes = report["binaries"] = {suite: sha(path) for suite, path in binaries.items()}
    if revision() != commit:
        raise ValueError("Revision changed during build")
    runs = report["runs"] = []
    candidates = {}
    seen = set()
    for suite, selectors in cases.items():
        binary = binaries[suite]
        for selector in selectors:
            log = directory / f"{suite}.{selector}.log"
            source = binding(suite, selector, cases)
            cmd = [str(binary), "--exact", selector, "--show-output", "--test-threads=1", "--color=never"]
            print(f"Running {suite}::{selector}", flush=True)
            run = {"source": source, "suite": suite, "selector": selector, "command": cmd, "log": log.name}
            runs.append(run)
            try:
                with log.open("xb") as output:
                    run["exit"] = subprocess.run(cmd, cwd=ROOT / "crates/connect-server", env=env,
                                                 stdout=output, stderr=subprocess.STDOUT, timeout=180).returncode
                if run["exit"]:
                    raise ValueError(f"Exit {run['exit']}")
                mode = renewal_mode(suite) if renew else dict(linked=linked, settled=settled, revoked=revoked)
                rows = run["decision_lines"] = decisions(log.read_text(), selector, live, **mode, seen=seen)
                for row in pending.intersection(rows):
                    candidates.setdefault(row, []).append(source)
            except (ValueError, subprocess.TimeoutExpired) as error:
                run["error"] = str(error)
                print(f"{source} failed: {error}", file=sys.stderr)
            finally:
                run["sha256"] = sha(log)
        if sha(binary) != hashes[suite]:
            raise ValueError(f"Binary changed during run: {suite}")
    if revision() != commit:
        raise ValueError("Revision changed during capture")
    report["review_candidates"] = candidates
    report["unobserved"] = sorted(pending - candidates.keys())
    print(f"Observed {len(candidates)}/{len(pending)} Open rules in passing tests. Review required.")
    if any("error" in run for run in runs):
        raise ValueError("Incomplete capture. Inspect each failed test before review")


def main():
    if (platform.system(), platform.machine()) != ("Linux", "aarch64"):
        raise SystemExit("Linux aarch64 required")
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--revoked", action="store_true", help="Collect only both revoked handoffs")
    group.add_argument("--settled", action="store_true", help="Collect only the pending move at return")
    group.add_argument("--linked", action="store_true", help="Collect only the signed linked handoff")
    group.add_argument("--additional", action="store_true", help="Collect the separate follow-up suite only")
    group.add_argument("--renew", action="store_true", help="Run every reviewed case again on this revision")
    args = parser.parse_args()
    base = ROOT / ".local"
    base.mkdir(exist_ok=True)
    directory = Path(tempfile.mkdtemp(dir=base, prefix="consultation-proof-"))
    print(directory, flush=True)
    report = {"platform": platform.platform(), "machine": platform.machine(),
              "started": time.time(), "complete": False}
    try:
        collect(directory, report, args.additional, linked=args.linked,
                settled=args.settled, revoked=args.revoked, renew=args.renew)
        report["complete"] = True
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        report["error"] = str(error)
        raise SystemExit(str(error)) from error
    finally:
        report["finished"] = time.time()
        (directory / "results.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
