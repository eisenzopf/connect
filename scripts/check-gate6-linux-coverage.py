#!/usr/bin/env python3
"""Join the approved Gate 6 plan to the reviewed Linux evidence without upgrading any verdict."""
import argparse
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
    "A6-22": ([9, 11, 27], "Qualify impairment, twenty handoffs and twenty moves per required topology, refusal and resource recovery."),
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
    if not refs:
        return '<p>No direct test, contract or report file identified in the recorded evidence.</p>'
    links = ''.join(f'<li><a href="../../{quote(ref)}">{escape(ref)}</a></li>' for ref in sorted(refs))
    return f'<details><summary>Recorded checks, contracts and reports ({len(refs)})</summary><ul>{links}</ul></details>'


def render(gate, tasks, register):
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
<a href="v0.1.1-linux-transactions.html">Test commands and source digests</a></p>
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
                out.append(task_sources(row))
            out.append('</section>')
    return '\n'.join(out) + '\n</html>\n'


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    result = render(*load())
    if args.write:
        OUTPUT.write_text(result)
    require(OUTPUT.read_text() == result, "Stale Gate 6 evidence links")
    print("Verified the 17 requirements, 28 acceptance criteria, 105 tasks and 27 transaction links.")
