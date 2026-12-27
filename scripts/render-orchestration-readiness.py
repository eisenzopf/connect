#!/usr/bin/env python3
"""Render the implementation entry page from the reviewed design inputs."""
import html
import json
from pathlib import Path

DOCS = Path(__file__).resolve().parents[1] / "docs/developer"
PACK = DOCS / "orchestration-readiness"


def load(name):
    return json.loads((PACK / name).read_text())


def link(name, label):
    return '<a href="orchestration-readiness/' + name + '">' + html.escape(label) + '</a>'


def render():
    profiles = load('profiles.json')
    model = load('model.yaml')
    traces = load('model-traces.json')
    review = load('design-reviews.json')
    parts = ['''<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Connect implementation entry</title><style>
body{max-width:53rem;margin:auto;padding:1.4rem;font:1.08rem/1.55 system-ui,sans-serif;color:#142a39;background:#fbfcfd}a{color:#075a80}h1,h2,h3{line-height:1.2}h1{font-size:clamp(1.9rem,5vw,2.8rem)}h2{margin-top:2.2rem}li{margin:.6rem 0}article{padding:1rem 1.2rem;margin:1rem 0;border-left:4px solid #41788b;background:#ecf3f5}code{overflow-wrap:anywhere}summary{cursor:pointer}nav{display:flex;flex-wrap:wrap;gap:1rem}details{margin:1.2rem 0}@media(prefers-color-scheme:dark){body{background:#14222f;color:#e5f0f3}a{color:#a3e4fe}article{background:#203546}}
</style></head><body><main><nav><a href="connect-voip3-uctp-design.html">Architecture</a><a href="connect-orchestration-state-machine-plan.html">Task plan</a><a href="connect-orchestration-verification.html">Verification tracker</a></nav>
<h1>Connect orchestration implementation entry</h1><p>The COS-02 reducer has passed its local component checks. <a href="connect-orchestration-verification.html#progress">See the scenario results and current work packet.</a> The audited product baseline is <code>725b8a5e</code>. The documentation branch starts at <code>d2297bd9</code>.</p>''']
    parts.append('<p>' + link('README.md','Implementation instructions and local check commands') + '</p>')
    parts.append('<p>For the native handoff slice, use the <a href="connect-session-runtime-proposal.html#selected-handoff-strategy">selected Rust Session ownership and delivery strategy</a> and its <a href="connect-orchestration-verification.html#handoff-strategy-verification">planned positive and counter-tests</a>. SQLite retains durable operation custody.</p>')
    sections = [
        ('CR-01 · Contract coverage', 'The 168 existing artifacts and 207 UCTP clauses map to 27 semantic families or 12 named boundaries. Each of the 32 differences between product and documentation baselines has a reconciliation instruction.', 'contract-bindings.json'),
        ('CR-02 · Wire contracts and limits', 'Five negotiated messages bind challenge, readiness, publication, receipt and takeover to the original physical operation. The typed Message and Artifact profile defines authorized history expansion, byte retrieval and revocation.', 'profiles.json'),
        ('CR-03 · Statechart and executor', f'{len(model["transitions"])} transition rows cover {len(model["events"])} normalized events. {len(traces["cases"])} executable design scenarios exercise the expected states and effects. Runtime native workers supply the physical evidence each guard needs.', 'model-guide.md'),
        ('CR-04 · Media and Store isolation', 'The source-bound rules cover all 169 application tables at schema 135, all 321 migration-defined triggers and 513 generated writer guards. Eleven integrated test specifications distinguish bookkeeping, actual withdrawal, rollback, promotion and expiry.', 'writer-rules.json'),
    ]
    for title, description, target in sections:
        parts.append('<article><h3>'+html.escape(title)+'</h3><p>'+html.escape(description)+'</p>'+link(target, 'Open reviewed specification')+'</article>')
    parts.append('<h2>First full handoff proof</h2><p>Keep the incumbent playing while the authorized successor prepares and privately decodes the tracks required by its profile. The first signed native profile requires PCMU audio. A profile carrying both audio and video also requires a decoded video keyframe before publication. Hold terminal SQL, publish the new selection once and drop the first notice. Confirm the successor receives the original publication and presents every required track. Measure decoded output and bounded retirement at the two receivers. Repeat with a real authority withdrawal and check the affected route and a separate unaffected route.</p>')
    parts.append('<p>The local defaults allow 10 seconds for preparation, 5 seconds for decoder readiness, 500 milliseconds of old receive eligibility after the cut and 5 seconds for notification. These are initial implementation settings. Existing matrix quality checks measure actual decoded output.</p>')
    parts.append('<h2>Implementation and review evidence</h2><ul>')
    for path,label in [('model.yaml','Statechart source'),('model-traces.json','Executable scenario traces'),('wire-profiles.schema.json','Wire shape definitions'),('profile-vectors.json','Positive and counterexample payloads'),('planned-proofs.json','126 planned qualification cases'),('gate-porting.json','93 acceptance items and porting scopes'),('design-reviews.json','Independent reviews and exact input hashes')]:
        parts.append('<li>'+link(path,label)+'</li>')
    parts.append('</ul>')
    for row in review["reviews"]:
        parts.append('<details><summary>'+html.escape(row['review_id']+' · '+row['reviewer'])+'</summary><p>'+html.escape(row['basis'])+'</p></details>')
    parts.append('<p>The evidence tracker records local component results. The 16-cell Linux matrix runs separately; the owner approved it on December 27, 2026.</p></main></body></html>')
    return '\n'.join(parts)+'\n'


if __name__ == '__main__':
    (DOCS/'connect-orchestration-readiness.html').write_text(render())
