#!/usr/bin/env python3
"""Join the migration tracker, historical regression run and current master IDs."""
import argparse
from collections import Counter
import csv
from functools import cache
import hashlib
from html import escape
import json
from pathlib import Path
import re
import subprocess

from runtime_validation_receipts import log_result, references, validate_receipts, verify_log

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs/developer"
BASE = "connect-runtime-regression-baseline.json"
SUPPLEMENTAL = "connect-runtime-supplemental.json"
# Dec 26 local macOS arm64 run, recorded in connect-runtime-signoff-28.md.
# The confirming tests and the later commit publishing the receipts differ.
SOURCE_COMMIT = "7cec7255b228c4308b059d9876a11a3acc3c671e"
RECEIPT_COMMIT = "c798459d1c84b1dbe09061a437f83ce5a59fdb42"
SUPPLEMENTAL_DIGEST = "0aae6a0a74d693ffa03ce8a3bafbbc133b7e447fc7867d2a611c9a3253f5a916"
BASE_DIGEST = "7211f0870dee5fdd19688c32d3e0ad9475cf7e90a976fc3055b1ee71ae174985"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    data = dict(pairs)
    require(len(data) == len(pairs), "Duplicate JSON key")
    return data


def read(name):
    return json.loads((DOC / name).read_text(), object_pairs_hook=unique)


def validate_scope(streams, index, baseline, manifest, register):
    tests = references(register)
    paths = {tuple(ref): set() for group in manifest["reviews"].values() for ref in group["checks"]}
    for group in manifest["reviews"].values():
        for ref in group["checks"]:
            paths[tuple(ref)].update(group["transactions"])
    require(set(streams) == {f"RT-{n}" for n in range(14)}, "Expected RT-0 through RT-13")
    selected, transactions = set(), set()
    for code, item in streams.items():
        require(item["title"].strip(), code)
        for field, kind, dest in (("transactions", "Transaction", transactions),
                                  ("checks", "Regression reference", selected)):
            ids = item[field]
            require(ids and len(ids) == len(set(ids)), f"Missing or duplicate {field} for {code}")
            for key in ids:
                require(index.get(key, {}).get("kind") == kind, f"Wrong link {code} {key}")
            dest.update(ids)
        covered = {tx for key in item["checks"] for tx in paths[tests[key]]}
        require(set(item["transactions"]) <= covered, code + " lacks a reviewed path to a transaction")
    require(transactions == {f"TX-{n:03}" for n in range(1, 28)}, "Incomplete transaction coverage")
    require(Counter(baseline.values()) == {"Passed": 230, "Failed": 24}, "Changed baseline results")
    require(all(index.get(k, {}).get("kind") == "Regression reference" for k in baseline),
            "Unknown baseline check")
    require(all(k in selected for k, v in baseline.items() if v == "Failed"),
            "Unassigned baseline failure")


def check_baseline(snapshot):
    require(hashlib.sha256((DOC / BASE).read_bytes()).hexdigest() == BASE_DIGEST,
            "The original 254 results are immutable")
    # An exported checkout may omit the earlier commit. The pinned digest above
    # still applies. In a full clone compare the actual original unrun IDs too.
    spec = snapshot["revision"] + ":docs/developer/connect-runtime-change-review.json"
    original = subprocess.run(["git", "show", spec], cwd=ROOT, capture_output=True)
    if original.returncode == 0:
        assigned = {k for row in json.loads(original.stdout)["runs"].values()
                    for k, v in row["cases"].items() if v == "Unrun"}
        require(set(snapshot["outcomes"]) == assigned, "Baseline IDs differ from original assignments")


def integrated_results(baseline, manifest, register, log_dir):
    filename = "connect-runtime-regression-rerun.json"
    require(hashlib.sha256((DOC / filename).read_bytes()).hexdigest() ==
            "26ca4928e50391a92a3c4d2e3fbded440aef7da90b9bdd5ba12314ea5a381254",
            "Changed integrated regression run")
    cases = {}
    runners = {key: run for run in manifest["runs"].values() for key in run["cases"]}
    tests = references(register)
    for name, group in read(filename)["runs"].items():
        if log_dir:
            raw = (log_dir / group["log"]).read_bytes()
            require(hashlib.sha256(raw).hexdigest() == group["sha256"], "Wrong integrated log " + name)
            log = raw.decode()
        for key, status in group["cases"].items():
            require(key not in cases and key in baseline, "Incorrect integrated case " + key)
            require(status in {"Passed", "Failed"}, "Missing outcome for " + key)
            if log_dir:
                require(log_result(runners[key], key, tests[key], log) == status, "Wrong result " + key)
            cases[key] = status
    require(cases.keys() == baseline.keys(), "Changed integrated assignment")
    return cases


def verify_registered_logs(manifest, register, log_dir):
    """Recompute the original log digest and each named result, including mixed-crate selections."""
    for name, run in manifest["runs"].items():
        files = run.get("logs", [])
        if not run.get("log_sha256"):
            require(not files and set(run["cases"].values()) == {"Unrun"}, "Unsupported result " + name)
            continue
        require(isinstance(files, list) and files and all(
            isinstance(path, str) and re.fullmatch(r"[a-z0-9_-]+\.log", path) for path in files
        ) and len(set(files)) == len(files), "Invalid log assignment for " + name)
        if log_dir:
            data = b"\n".join((log_dir / path).read_bytes() for path in files)
            verify_log(run, register, data)


def supplemental(index, log_dir):
    return verify_supplemental(index, log_dir, read(SUPPLEMENTAL), lambda path: (ROOT / path).read_bytes())


def verify_supplemental(index, log_dir, records, source):
    rows = []
    require(records, "Missing supplemental evidence")
    seen = set()
    for name, group in records.items():
        require(re.fullmatch(r"[a-z0-9_-]+\.log", group["log"]), name)
        require(re.fullmatch(r"[a-f0-9]{64}", group["sha256"]), name)
        if log_dir:
            data = (log_dir / group["log"]).read_bytes()
            require(hashlib.sha256(data).hexdigest() == group["sha256"], f"Wrong log for {name}")
            log = data.decode()
        for path, digest in group["sources"].items():
            require(hashlib.sha256(source(path)).hexdigest() == digest,
                    f"Changed input to {name} in {path}")
        require(group["checks"] and group["sources"], name)
        for item in group["checks"]:
            path, symbol, state = item["path"], item["symbol"], item["result"]
            require(path in group["sources"] and state in {"Passed", "Failed"}, name)
            target = symbol.split("::")[-1]
            require(re.search(r"\bfn\s+" + re.escape(target) + r"\s*\(", source(path).decode()),
                    "Missing test " + symbol)
            if log_dir:
                run = {"runner": "cargo", "integration_target": item["binary"],
                       "modules": {"proof": symbol.rpartition("::")[0]}}
                require(log_result(run, "proof", (path, target), log) == state, "Log mismatch " + symbol)
                label = "successes" if state == "Passed" else "failures"
                blocks = re.split(r"^[ \t]*Running +", log, flags=re.M)[1:]
                lists = [outcome for block in blocks
                         if re.match(r"(?:unittests src/lib|tests/\w+)\.rs \((?:[^\n]*/)?"
                                     + re.escape(item["binary"]) + r"-[a-f0-9]+\)\s", block)
                         for outcome, names in re.findall(r"^(successes|failures):\n((?:    [^\n]+\n)+)", block, re.M)
                         if "    " + symbol in names.splitlines()]
                require(lists == [label], "Missing or ambiguous runner list for " + symbol)
            stream = item["stream"]
            key = (item["binary"], symbol)
            require(key not in seen, "Duplicate evidence for " + symbol)
            seen.add(key)
            require(stream in index, "Missing workstream " + stream)
            rows.append(f'<tr><td><a href="#{stream}">{stream}</a></td>'
                        f'<td><a href="../../{escape(path)}">{escape(symbol)}</a></td>'
                        f'<td>{state}</td><td>{escape(name)}</td></tr>')
    return "".join(rows)


def historical_blob(commit, path):
    spec = f"{commit}^{{commit}}:{path}"
    result = subprocess.run(["git", "--no-replace-objects", "cat-file", "blob", spec],
                            cwd=ROOT, capture_output=True)
    require(result.returncode == 0, f"Missing historical input {spec}. Full Git history is required.")
    return result.stdout


def historical(log_dir):
    """Audit only the published supplemental run. Never render or accept workstreams."""
    raw = (DOC / SUPPLEMENTAL).read_bytes()
    require(hashlib.sha256(raw).hexdigest() == SUPPLEMENTAL_DIGEST, "Changed supplemental receipt")
    require(historical_blob(RECEIPT_COMMIT, "docs/developer/" + SUPPLEMENTAL) == raw,
            "Supplemental receipt differs from its publication commit")
    records = json.loads(raw, object_pairs_hook=unique)
    index = json.loads(historical_blob(RECEIPT_COMMIT, "docs/developer/connect-runtime-workstreams.json"),
                       object_pairs_hook=unique)

    @cache
    def original(path):
        return historical_blob(SOURCE_COMMIT, path)

    verify_supplemental(index, log_dir, records, original)
    checks = [item for group in records.values() for item in group["checks"]]
    paths = {path for group in records.values() for path in group["sources"]}
    changed = {}
    for path in sorted(paths):
        current = ROOT / path
        if not current.is_file() or current.is_symlink():
            changed[path] = "missing or replaced"
        elif current.read_bytes() != original(path):
            changed[path] = "changed"

    report = ["Historical supplemental receipts only (macOS arm64, 2026-12-26)",
              f"Source commit {SOURCE_COMMIT}", f"Receipt commit {RECEIPT_COMMIT}",
              f"Verified receipt SHA-256 {SUPPLEMENTAL_DIGEST}",
              f"{len(records)} groups, {len(checks)} recorded checks, {len(paths)} distinct historical inputs.",
              "Raw logs verified." if log_dir else "Raw logs not supplied. Only recorded digests and source bindings verified.",
              "Current working tree compared with the historical inputs:"]
    affected = Counter()
    groups = 0
    for name, group in records.items():
        stale = changed.keys() & group["sources"].keys()
        if stale:
            groups += 1
            affected.update(item["stream"] for item in group["checks"])
            report.append(f"  {name} ({len(group['checks'])} recorded checks)")
            report.extend(f"    {changed[p]}  {p}" for p in sorted(stale))
    report.append(f"{len(changed)} distinct inputs differ in {groups} groups affecting {sum(affected.values())} checks.")
    if affected:
        report.append("Requalification required: " + ", ".join(
            f"{key} ({affected[key]})" for key in sorted(affected, key=lambda key: int(key.split("-")[1]))))
    report.append("No current behavior, Linux qualification or workstream acceptance inferred.")
    return "\n".join(report), bool(changed)


def table(headings, body):
    return ("<table><thead><tr>" + "".join(f"<th>{h}</th>" for h in headings) +
            "</tr></thead><tbody>" + body + "</tbody></table>")


def render(log_dir):
    snapshot = read(BASE)
    check_baseline(snapshot)
    baseline = snapshot["outcomes"]
    streams = read("connect-runtime-workstreams.json")
    with (DOC / "connect-top-down-validation.csv").open(newline="") as fp:
        index = {row["code"]: row for row in csv.DictReader(fp)}
    manifest = read("connect-runtime-change-review.json")
    register = read("connect-validation-ids.json")
    validate_scope(streams, index, baseline, manifest, register)
    integrated = integrated_results(baseline, manifest, register, log_dir)
    current = validate_receipts(manifest, register)
    verify_registered_logs(manifest, register, log_dir)
    for key, (status, _) in current.items():
        require(index[key]["status"] == status, "Stale master status for " + key)
    tracker = (DOC / "session-runtime-migration-status.html").read_text()
    stages = json.loads(re.search(r"^stages:(\{.*?\}),$", tracker, re.M)[1], object_pairs_hook=unique)
    work = json.loads(re.search(r"^ws:(\[.*?\]),\s*issues:", tracker, re.M | re.S)[1])
    require([row[0] for row in work] == list(streams), "Tracker order or IDs changed")

    require(set(stages) == {row[0] for row in work if row[2] == "prog"},
            "Only open workstreams require a next step")
    require(set(stages.values()) <= {"Measure", "Load test", "Verify", "Recovery", "Retest", "Fix", "Qualify"},
            "Unknown workstream action")

    def link(key):
        page = index[key]["page"]
        require(page.endswith("#" + key) and (DOC / page.split("#")[0]).is_file(), key)
        return f'<a href="{page}" title="{escape(index[key]["title"])}">{key}</a>'

    def counts(ids):
        stats = Counter(current[key][0] for key in ids)
        return f'{stats["Passed"]} passed · {stats["Failed"]} failed · {stats["Unrun"]} unrun'

    reports = {
        'Independent alignment review': 'connect-runtime-review-alignment.md',
        'Independent behavior review': 'connect-runtime-review-behavior.md',
    }
    for title, file in reports.items():
        report = (DOC / file).read_text()
        for code in streams:
            require(f'[{code}](connect-runtime-workstreams.html#{code})' in report,
                    f'{title} omits {code}')
    reviews_html = ' · '.join(f'<a href="{file}">{title}</a>' for title, file in reports.items())
    for name, label in (("cutover", "Mounted Store and cutover"), ("journal", "Journal and authorization"), ("signed", "Signed media and controls")):
        file = f"connect-runtime-review-{name}.md"
        require((DOC / file).is_file(), "Missing scoped review " + file)
        reviews_html += f' · <a href="{file}">{label}</a>'
    cards = []
    for code, title, state, proof, remaining in work:
        group = streams[code]
        require(group["title"] == title and state in {"idle", "prog", "done"}, "Unknown status " + code)
        if state == "done":
            require(all(current[key][0] == "Passed" for key in group["checks"]), code + " has pending checks")
            reviews = group.get("acceptance", {})
            require(isinstance(reviews, dict) and len(reviews) >= 2, code + " needs two reviews")
            authors = {k.strip().casefold() for k in reviews if k.strip()}
            paths = {(DOC / v).resolve() for v in reviews.values() if v}
            require(len(authors) == len(paths) == len(reviews) and
                    all(v.is_relative_to(DOC.resolve()) and v.is_file() and code in v.read_text()
                        for v in paths), code + " needs independent review files in the repository")
            require(all(check["result"] == "Passed"
                        for record in read("connect-runtime-supplemental.json").values()
                        for check in record["checks"] if check["stream"] == code),
                    code + " has a failed supplemental check")
        else:
            require(remaining, "Missing outstanding evidence for " + code)
        status = stages[code] if state == "prog" else {"idle": "Planned", "done": "Accepted"}[state]
        tx = " ".join(map(link, group["transactions"]))
        checks = " ".join(map(link, group["checks"]))
        cards.append(f'<article id="{code}"><h3>{code} · {escape(title)}</h3><p>{tx}</p>'
                     f'<p>{escape(proof)}</p><p><b>{status}</b> · {escape(remaining)}</p>'
                     f'<p>Selected checks · {counts(group["checks"])}</p><p>{checks}</p></article>')
    cases = []
    for key in sorted(baseline, key=lambda k: (current[k][0] == "Passed", baseline[k], int(k.split("-")[1]))):
        result = current[key][0]
        changed = ' class="failure"' if result != "Passed" else ""
        cases.append(f'<tr{changed}><td>{link(key)}</td><td>{escape(index[key]["title"])}</td>'
                     f'<td>{baseline[key]}</td><td>{integrated[key]}</td><td>{result}</td></tr>')
    extra = supplemental(streams, log_dir)
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Runtime migration evidence · Connect</title>
<style>
body{{max-width:78rem;margin:auto;padding:1.5rem;font:16px/1.55 system-ui;color:#183143;background:#f6f9fa}}
nav,a{{color:#005878}}a{{text-underline-offset:.16em}}nav,article p:last-child{{line-height:2}}
section{{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(29rem,100%),1fr));gap:1rem}}
article,table{{background:white;border:1px solid #cadce4}}article{{padding:0 1.25rem;border-radius:.65rem}}
article:target{{border-color:#00776a;outline:2px solid #00776a}}h2{{margin-top:2rem}}
td,th{{text-align:left;padding:.65rem;border-bottom:1px solid #cadce4;overflow-wrap:anywhere}}
th{{background:#12384b;color:white;position:sticky;top:0}}table{{width:100%;border-collapse:collapse}}
.failure{{background:#ffe8d7}}@media(max-width:42rem){{body{{padding:.6rem}}td,th{{padding:.3rem;font-size:.82rem}}}}
</style></head><body>
<nav><a href="session-runtime-migration-status.html#workstreams">Migration tracker</a> ·
<a href="connect-contract-master.html">Contract master</a> · <a href="connect-top-down-validation.html">Validation index</a> ·
<a href="#supplemental">Additional tests</a> · <a href="#baseline">254 checks</a></nav>
<h1>Runtime migration evidence</h1>
<p>14 overlapping workstreams cover 27 transaction groups. Each card links selected regression cases.
A passing case establishes its recorded scope. Deployment, failure recovery and independent reviews have separate requirements.</p>
<p>{reviews_html}</p>
<p>Each review is dated. The reports identify outstanding checks and the scope of each review. A review link alone cannot mark a workstream accepted.</p>
<section>{''.join(cards)}</section>
<h2 id="supplemental">Additional tests</h2>
<p>The <a href="connect-runtime-supplemental.json">receipts</a> bind test sources and local log fingerprints.
These results do not increase the number of registered checks.</p>
{table(["Area", "Test", "Result", "Run"], extra)}
<h2 id="baseline">Original 254 checks</h2>
<p>The <a href="{BASE}">Mac arm64 run at ef29bdcfe</a> recorded 230 passes and 24 failures.
The <a href="connect-runtime-regression-rerun.json">integrated rerun</a> recorded {sum(v == "Passed" for v in integrated.values())} passes. The <a href="connect-runtime-change-review.json">current receipts</a> for the same IDs show {counts(baseline)}.
Across the full register, {counts(current)}. Each ID opens its evidence and reverse links.</p>
{table(["ID", "Check", "Initial", "Rerun", "Current"], ''.join(cases))}
</body></html>
"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--historical", action="store_true",
                      help="Audit only the pinned Mac supplemental receipts. Exit 2 on current input drift, 1 on invalid history.")
    parser.add_argument("--log-dir", type=Path,
                        help="Verify raw logs for the selected scope (supplemental only with --historical)")
    args = parser.parse_args()
    if args.historical:
        try:
            report, drift = historical(args.log_dir)
        except (OSError, ValueError) as error:
            parser.exit(1, f"Historical audit failed: {error}\n")
        print(report)
        raise SystemExit(2 if drift else 0)
    page = DOC / "connect-runtime-workstreams.html"
    text = render(args.log_dir)
    if args.write:
        page.write_text(text)
    require(page.read_text() == text, "Stale migration evidence page")
    print("14 workstreams, 27 transactions and 254 original regression IDs verified against the master index.")
