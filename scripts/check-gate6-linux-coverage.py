#!/usr/bin/env python3
"""Join the approved Gate 6 plan to the reviewed Linux evidence without upgrading any verdict."""
import argparse
import hashlib
import json
import re
import runpy
from html import escape
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs"
OUTPUT = DOC / "releases/v0.1.1-gate6.html"

# Transaction numbers identify related component evidence. They do not by
# themselves prove the criterion, especially for external and human exercises.
SCOPE = {
    "A6-01": ([1, 3, 5, 8, 9, 11, 12, 13], "Check the six lifecycles against SDK naming and the application journey."),
    "A6-02": ([5, 7, 19, 22, 24], "Reconcile the protocol audit with the current wire registry. WIRE-065 lacks signed observation delivery."),
    "A6-03": ([13, 23, 24], "Verify enrollment, endpoint discovery, exercise of delegated rights and immediate withdrawal."),
    "A6-04": ([14, 15, 16, 17, 21], "Exercise addressed sends, offline replay, recipient removal and interrupted file transfers."),
    "A6-05": ([13, 14, 16, 21, 22, 23], "Test excluded readers across history, search, recordings, exports and live subscriptions."),
    "A6-06": ([1, 2, 3, 4, 5, 6, 8], "Test connected presence separately from membership, simultaneous devices, per-stream controls and reconnect grace."),
    "A6-07": ([8, 10], "Verify private isolation and return. Review YAML-067, YAML-187 and YAML-193 against durable service admission."),
    "A6-08": ([10, 11, 18], "Measure private handoff, late loss, cancellation and continuous retained audio through confirmation."),
    "A6-09": ([5, 7, 9, 18, 19, 25, 27], "Verify takeover and rollback on each transport. Include a moved SIP leg and return to native media."),
    "A6-10": ([18, 20, 21, 22, 27], "Correlate the original operation, durable checkpoints, replay, loss, revocation and restart."),
    "A6-11": ([21, 22, 23, 25], "Exercise the external worker with scoped context, observations and withdrawal in flight."),
    "A6-12": ([4, 19, 25, 26], "Check supported connector lifecycles, duplicate replies, cancellation and uncertain external effects."),
    "A6-13": ([5, 6, 7, 8, 9, 24], "Run native QUIC in both network profiles with both signature algorithms."),
    "A6-14": ([5, 7, 9, 21, 24], "Run Chrome WebTransport and Chrome and Firefox WSS/WebRTC, including fallback, renewal and revocation."),
    "A6-15": ([], "Qualify the Linux ARM64 hosting profile. A local network fixture cannot prove operation from another network."),
    "A6-16": ([], "Exercise a separately implemented parser, state machine and transport against the candidate."),
    "A6-17": ([7, 18, 19, 20, 21, 24], "Demonstrate DTMF and quality reports, signing, expiration, refresh, transport loss and refusal on the installed protocol."),
    "A6-18": ([13, 16, 21, 26], "Verify vCon retrieval, recording consent, scoped exports and refusal after rights change."),
    "A6-19": ([], "Use G6-070 on the same source as the versioned clean installs. Verify all five surfaces and explicit unsupported results."),
    "A6-20": ([], "Record three independent developers’ timed first-use results."),
    "A6-21": ([], "Run the reference application through the complete public flow, including restart and recovery."),
    "A6-22": ([9, 11, 27], "Verify at least twenty successful handoffs and four device moves per required topology, impairment, refusal and resource recovery."),
    "A6-23": ([], "Prove each retained capability and restore path with a current test. Exclusions need an exact ID and reason."),
    "A6-24": ([], "Exercise the published commands, tutorials and examples against the generated HTTP and SDK references."),
    "A6-25": ([], "Record an independent connector contribution and clean install without private workspace paths."),
    "A6-26": ([], "Rebuild the Linux ARM64 distribution, compare hashes and provenance, and exercise fresh installation and restore."),
    "A6-27": ([], "Reconcile open reviews, exact package identities and owner acceptance. Publication remains separate."),
    "A6-28": ([], "Require G6-093 limits and designated consenting endpoints before the live provider exercise."),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def load():
    gate = json.loads((DOC / "gate-6-acceptance.json").read_text())
    source = (DOC / gate["implementation"]).read_text()
    plan = json.loads(re.search(r'<script id="plan-data" type="application/json">(.*?)</script>', source, re.S)[1])
    register = json.loads((DOC / "releases/v0.1.1-linux-transactions.json").read_text())
    proof = runpy.run_path(str(ROOT / "scripts/check-linux-transaction-proof.py"))
    require(register == proof["collect"](proof["inputs"]()), "Regenerate and review Linux transaction evidence")
    return gate, plan["tasks"], register


# The original plan has no evidence links for these tasks. Link the
# executable checks and review inputs separately from recorded outcomes.
SUPPLEMENT = {
    70: ("Installed SDK comparison", ["scripts/check-gate-6-sdks.py", "contracts/sdk-gate-6-api.json"]),
    74: ("Local browser rehearsal", ["scripts/check-reference-app-stages.mjs", "examples/parley-on-connect/app/assistant.test.mjs"]),
    75: ("Simulated telephone and text", ["scripts/check-reference-app-contacts.mjs", "examples/parley-on-connect/tests/sip.test.mjs", "examples/parley-on-connect/tests/sms.test.mjs"]),
    76: ("Private audience and takeover", ["scripts/check-reference-app-stages.mjs", "examples/parley-on-connect/app/consultation.test.mjs"]),
    77: ("Device movement and refusal", ["scripts/check-reference-app-devices.mjs", "scripts/check-reference-app-journey-move.mjs"]),
    78: ("Restart rehearsal", ["scripts/check-reference-app-continuity.mjs", "examples/parley-on-connect/app/intents.test.mjs"]),
    79: ("Installed application review", ["scripts/check-reference-app-installed.mjs", "examples/parley-on-connect/README.md"]),
    80: ("Human review and live model required", ["examples/parley-on-connect/worker/README.md", "examples/parley-on-connect/worker/model.test.mjs"]),
    84: ("Tutorial walkthrough required", ["docs/tutorials/parley.html", "examples/parley-on-connect/README.md"]),
    85: ("Reference review", ["scripts/check-gate6-http-inventory.py", "docs/reference/server-http.html", "docs/reference/sdk.html", "docs/reference/protocol.html"]),
    86: ("Remote operator review", ["docs/developer/remote-media-configuration.md", "docs/developer/remote-telephone-rehearsal.md", "docs/releases/v0.1.1-carrier-guide.md"]),
    87: ("Contribution review", ["docs/contributing/connectors.md", "docs/contributing/independent-client.md", "scripts/check-connector-contract.py"]),
    89: ("Public copy review required", ["README.md", "docs/releases/v0.1.1.md"]),
    90: ("Examples and reference review", ["scripts/check-examples.py", "scripts/rehearse-reference-examples.py", "docs/reference/index.html"]),
    91: ("Independent people required", ["docs/tutorials/parley.html", "docs/contributing/connectors.md"]),
    92: ("Run and adjudicate the inventory", ["scripts/fixtures/confirming-run-commands.txt", "scripts/run-named-evidence.py", "scripts/check-named-evidence-ran.py"]),
    93: ("Approved endpoints and limits required", ["docs/developer/remote-browser-rehearsal.md", "docs/developer/remote-telephone-rehearsal.md"]),
    94: ("Independent control and media checks", ["scripts/check-independent-uctp.py", "examples/independent-uctp-client/test_connect2.py", "docs/developer/native-media-rehearsal.md"]),
    95: ("Transport and remote exercise", ["docs/developer/gate-6-matrix-execution.md", "scripts/check-gate-6-transports.py"]),
    96: ("Authorization and failure exercises", ["scripts/check-gate6-credential-revocation.py", "scripts/check-gate6-authority-fences.py", "scripts/check-gate6-private-consult.py"]),
    97: ("Retained behavior and restore", ["scripts/check-named-evidence-ran.py", "scripts/check-linux-installation.py"]),
    98: ("Load and continuity required", ["docs/developer/connect-load-test.html", "scripts/check-linux-transaction-proof.py"]),
    99: ("Independent timed walkthrough required", ["docs/tutorials/parley.html", "examples/connector-contribution/README.md"]),
    100: ("Approved provider trial required", ["docs/developer/remote-telephone-rehearsal.md", "scripts/check-gate6-incoming-calls.py"]),
    101: ("Reviewers must sign off", ["scripts/check-release-review.py", "docs/releases/v0.1.1-review.md"]),
    102: ("Build, install and restore", ["scripts/check-linux-package-build.py", "scripts/check-linux-installation.py", "scripts/check-sdk-native-installation.py"]),
    103: ("Reconcile the candidate evidence", ["scripts/check-top-down-validation.py", "scripts/check-contract-master.py", "docs/gate-6-acceptance.json"]),
    104: ("Release handoff review required", ["docs/releases/v0.1.1.md", "docs/releases/v0.1.1-carrier-guide.md"]),
    105: ("Owner disposition required", ["docs/gate-6-acceptance.json", "docs/releases/v0.1.1.md"]),
}


# These links supplement the original plan. Keep development evidence
# separate from qualification and distinguish unsatisfied conditions.
CURRENT = {
    'G6-038': ('Grace and connected presence', 'v0.1.1.md#linux-supplemental-and-mounted-regressions'),
    'G6-039': ('Moved telephone consultation still open', '../developer/moved-phone-controls.md'),
    'G6-040': ('Measured native switch and audio interruptions', 'v0.1.1.md#linux-application-and-takeover-checks'),
    'G6-041': ('Movement, lost replies and cancellation', 'v0.1.1.md#linux-supplemental-and-mounted-regressions'),
    'G6-047': ('Restart and uncertain submission', 'v0.1.1.md#linux-application-and-takeover-checks'),
    'G6-058': ('Four focused exercises required before the 16 Linux cells',
               '../developer/gate-6-matrix-execution.md#status-after-the-session-runtime-migration'),
    'G6-070': ('Installed package evidence by revision', 'v0.1.1.md#installed-sdk-evidence'),
    'G6-094': ('Independent client component results', 'v0.1.1.md#linux-application-and-takeover-checks'),
    'G6-096': ('108 Linux supplemental results and changes since the historical checks', 'v0.1.1-supplemental.json'),
    'G6-097': ('Platform exclusions and outstanding Linux requirements',
               '../engineering/gate-6-tests-not-ported.md#linux-arm64-platform-decisions'),
    'G6-103': ('Outstanding master entries', 'v0.1.1-review.md'),
}


def task_sources(task):
    # The plan mixes filenames and free-form checkpoint notes. Never publish
    # machine-local paths. The source plan retains the full historical record.
    pattern = r"(?<![\w./-])(?:scripts|crates|sdk|contracts|docs/evidence/gate-6)/[a-zA-Z0-9_./-]+"
    refs = set()
    for ref in re.findall(pattern, task["evidence"]):
        ref = ref.rstrip(".")
        if ".." in Path(ref).parts or not (ROOT / ref).is_file():
            continue
        if ref.startswith(("scripts/", "contracts/")) or "/tests/" in ref or ref.endswith(".json"):
            refs.add(ref)
    supplemental = SUPPLEMENT.get(int(task['id'][3:]))
    require(bool(refs) or supplemental, f"Review proof mapping for {task['id']}")
    if supplemental:
        label, paths = supplemental
        require(paths and all((ROOT / ref).is_file() for ref in paths), f"Missing review input for {task['id']}")
        links = ''.join(f'<li><a href="../../{quote(ref)}">{escape(ref)}</a></li>' for ref in paths)
        return f'<p>{escape(label)} · Review inputs only</p><ul>{links}</ul>'
    links = ''.join(f'<li><a href="../../{quote(ref)}">{escape(ref)}</a></li>' for ref in sorted(refs))
    return f'<details><summary>Recorded checks, contracts and reports ({len(refs)})</summary><ul>{links}</ul></details>'


def verify_observations(run, checks):
    for name, expected in run.get("observations", {}).items():
        found = [check.get("facts", {}) for check in checks if check["name"] == name]
        require(len(found) == 1 and expected.items() <= found[0].items(), f"Observed facts differ for {name}")


def journey(directory=None):
    raw = (OUTPUT.parent / "v0.1.1-journey.json").read_bytes()
    require(hashlib.sha256(raw).hexdigest() == "6ed10a87a46539a4995dd909c140674fb16b7bf46020c2329cefb21ff057631c", "Review the reference run")
    data = json.loads(raw)
    links = {}
    for name, run in data["results"].items():
        require(run["passed"] and not run["task_complete"], "Scope change")
        require((ROOT / run["script"]).is_file(), "Missing journey script")
        if directory:
            report = (directory / (name + "-b") / "report.json").read_bytes()
            require(hashlib.sha256(report).hexdigest() == run["report_sha256"], name)
            result = json.loads(report)
            require(result["source_clean"] and result["source_revision"] == data["source"]
                    and result["binary_sha256"] == data["server_sha256"]
                    and result["passed"] and not result["task_complete"]
                    and result["platform"] == "linux" and result["architecture"] == "arm64"
                    and result["browser_version"] == run["browser"] and result["node"] == run["node"]
                    and result["stopped"] and all(stop["code"] == 0 for stop in result["stopped"])
                    and [c["name"] for c in result["checks"]] == run["checks"], name)
            verify_observations(run, result["checks"])
        for task in run["tasks"]:
            require(run["script"] in SUPPLEMENT[int(task[3:])][1], "Wrong journey binding")
            links.setdefault(task, []).append(
                f'<details><summary>{escape(name)} · {len(run["checks"])} checks passed at {data["source"][:9]}</summary>'
                '<p>Local simulated peers. The full task remains open.</p><ul>'
                + ''.join(f'<li>{escape(check)}</li>' for check in run["checks"]) + '</ul>'
                + ''.join(f'<p>{escape(check)} · <code>{escape(json.dumps(facts))}</code></p>'
                          for check, facts in run.get("observations", {}).items()) + '</details>')
    return links


def render(gate, tasks, register):
    runs = journey()
    tx = register["transactions"]
    criteria = gate["acceptance"]
    needs = gate["requirements"]
    ids = set(SCOPE)
    require(ids == {f"A6-{n:02}" for n in range(1, 29)}, "Criterion IDs")
    require(len(criteria) == 28 and {item["id"] for item in criteria} == ids, "Review every criterion")
    require(len(tasks) == 105 and {t["id"] for t in tasks} == {f"G6-{n:03}" for n in range(1,106)}, "Task IDs")
    require(len(needs) == 17 and {n["id"] for n in needs} == {f"R6-{i:02}" for i in range(1,18)}, "Requirement IDs")
    require(set(tx) == {f"TX-{n:03}" for n in range(1,28)}, "Transaction IDs")
    require({f"TX-{n:03}" for numbers, _ in SCOPE.values() for n in numbers} == set(tx), "Transaction coverage")
    for row in tasks + needs:
        links = row["acceptance"]
        if isinstance(links, str):
            links = links.split()
        require(links and len(links) == len(set(links)) and set(links) <= ids, row["id"])
    out = ['''<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Gate 6 · Linux evidence review · Connect v0.1.1</title>
<style>body{font:16px/1.55 system-ui;max-width:75rem;padding:2vw;margin:auto;color:#142f3e}
a{color:#09597f}nav,summary{font-weight:600}table{border-collapse:collapse;width:100%;font-size:.93rem}
td,th{padding:.75rem;text-align:left;vertical-align:top;border-bottom:1px solid #c9dadf}
th{background:#edf5f8}td:first-child{min-width:10rem}details{margin:.65rem 0}
summary{cursor:pointer}section{padding:.8rem;border-bottom:1px solid #c9dadf}
:target{background:#fff3ca}code{overflow-wrap:anywhere}p{max-width:88ch}
@media(max-width:700px){td,th{display:block}th{display:none}}</style>
<nav><a href="v0.1.1.md">Release</a> · <a href="../developer/connect-contract-master.html">Contract master</a> ·
<a href="../../contracts/sdk-gate-6-api.json">SDK specification</a> · <a href="v0.1.1-carrier-guide.md">Carrier guide</a> ·
<a href="v0.1.1-review.md">Open obligations</a> · <a href="../developer/gate-6-matrix-execution.md">Transport matrix</a> ·
<a href="../engineering/gate-6-tests-not-ported.md">Excluded and historical tests</a></nav>
<h1>Gate 6 · Linux evidence review</h1>
<p>17 requirements · 28 acceptance criteria · 105 implementation tasks · 27 runtime transactions</p>
<p>Each criterion links to the required proof and related tasks. Expand a transaction to inspect
the exact Linux selectors and results. A test can appear under several criteria and counts only once.
These results describe the recorded revisions. No criterion has a verified full equivalent on a frozen build yet. Component evidence can cover part of a criterion.
Approval requires equivalent behavior on the candidate, including applicable refusal and recovery cases.
The original plan retains historical platforms. This review targets Linux ARM64.</p>
<p><a href="#requirements">Requirements</a> · <a href="#tasks">Task index</a> ·
<a href="v0.1.1-linux-transactions.html">Test commands and source digests</a> ·
<a href="v0.1.1-journey.json">Five application reports and 66 check names</a></p>
<table><thead><tr><th>Criterion and recorded status</th><th>Verification needed</th><th>Implementation tasks</th></tr></thead><tbody>''']
    for item in criteria:
        key = item["id"]
        links = item["implementation_items"]
        require(sorted(links) == sorted(t["id"] for t in tasks if key in t["acceptance"].split()),
                f"Mismatch in task links for {key}")
        require(sorted(item["requirements"]) == sorted(n["id"] for n in needs if key in n["acceptance"]),
                f"Mismatch in requirement links for {key}")
        numbers, question = SCOPE[key]
        require(len(numbers) == len(set(numbers)), f"Duplicate transaction for {key}")
        out.append(f'<tr id="{key}"><td><strong>{key}</strong><br>{escape(item["title"])}<br>{escape(item["status"])}<br>')
        out.extend(f'<a href="#{n["id"]}">{n["id"]}</a> ' for n in needs if key in n["acceptance"])
        out.append(f'</td><td>{escape(question)}<details><summary>Required proof</summary>{escape(item["proof"])}</details>')
        for number in numbers:
            code = f"TX-{number:03}"
            row = tx[code]
            out.append(f'<details><summary>{code} · {escape(row["title"])} · {escape(row["linux_status"])}</summary>'
                       f'<p>{escape(row["linux_scope"])}</p>'
                       f'<a href="v0.1.1-linux-transactions.html#{code}">Commands, failures and limits</a><ul>')
            for case in row["linux_cases"]:
                rev = register["linux_reports"][case["run"]]["commit"]
                out.append(f'<li>{escape(case["role"])} · {escape(case["result"])} at {escape(rev[:9])} · '
                           f'<code>{escape(case["program"])} / {escape(case["selector"])}</code></li>')
            out.append('</ul></details>')
        if not numbers:
            out.append('<p>Requires a separate exercise or review.</p>')
        out.append('</td><td>' + ' '.join(f'<a href="#{t}">{t}</a>' for t in links) + '</td></tr>')
    out.append('</tbody></table>')
    for title, rows in [('Requirements', needs), ('Tasks', tasks)]:
        out.append(f'<h2 id="{title.lower()}">{title}</h2>')
        for row in rows:
            key = row["id"]
            if title == "Tasks":
                links, proof = row["acceptance"].split(), row["verify"]
                label = f'<a href="../connect-gate-6-implementation.html#{key}">{key}</a>'
            else:
                links, proof, label = row["acceptance"], row["outcome"], key
            out.append(f'<section id="{key}"><strong>{label} · {escape(row["title"])}</strong><p>{escape(proof)}</p>')
            out.append(' '.join(f'<a href="#{k}">{k}</a>' for k in links))
            if title == "Tasks":
                if key in CURRENT:
                    description, path = CURRENT[key]
                    out.append(f'<p><a href="{path}">{escape(description)}</a></p>')
                out.append(task_sources(row))
                out.extend(runs.get(key, []))
            out.append('</section>')
    return '\n'.join(out) + '\n</html>\n'


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    parser.add_argument("--verify-journey", type=Path, help="Compare the five private Linux reports")
    args = parser.parse_args()
    if args.verify_journey:
        journey(args.verify_journey)
    result = render(*load())
    if args.write:
        OUTPUT.write_text(result)
    require(OUTPUT.read_text() == result, "Stale Gate 6 evidence links")
    print("Verified the 17 requirements, 28 acceptance criteria, 105 tasks and 27 transaction links.")
