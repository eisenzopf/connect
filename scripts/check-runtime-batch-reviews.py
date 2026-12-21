#!/usr/bin/env python3
"""Validate independent review rounds against the live batch and the master index."""
import argparse
import csv
import json
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
STEM = 'connect-runtime-batch-reviews'


def unique(pairs):
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError("Duplicate review key")
    return values


def render():
    batch = json.loads((DOC / 'connect-runtime-active-batch.json').read_text(), object_pairs_hook=unique)
    reviews = json.loads((DOC / (STEM + '.json')).read_text(), object_pairs_hook=unique)
    with (DOC / 'connect-top-down-validation.csv').open(newline='') as source:
        index = {row['code']: row for row in csv.DictReader(source)}
    rounds = [
        ('independent_runtime57', 'independent_sdk57'),
        ('independent_runtime54', 'independent_sdk54'),
        ('independent_runtime52', 'independent_sdk52'),
        ('independent_runtime44', 'independent_sdk44'),
        ('independent_runtime42', 'independent_sdk42'),
        ('independent_runtime41', 'independent_sdk41'),
        ('independent_runtime40', 'independent_sdk40'),
        ('independent_runtime34', 'independent_sdk33'),
        ('independent_runtime_followup', 'independent_sdk_followup'),
        ('independent_runtime_dec20', 'independent_sdk_dec20'),
        ('plan_scope_check20', 'sdk_scope_check20'),
    ]
    ordered = [name for pair in rounds for name in pair]
    if len(batch) != 28 or set(reviews) != set(ordered) or len(set(ordered)) != len(ordered):
        raise ValueError('Review coverage changed')
    current = rounds[0]
    blocked = {code for name in current for code, item in reviews[name]['items'].items() if item['verdict'] == 'blocked'}
    approved = {code for code in batch if all(
        reviews[name]['items'][code]['verdict'] == 'approved' for name in current)}
    for code, entry in batch.items():
        if entry['coding'] != 'Verified':
            continue
        record = entry.get('verification', {})
        if (code not in approved or set(record.get('reviewers', [])) != set(current)
                or 'docs/developer/connect-runtime-batch-reviews.html' not in record.get('evidence', [])):
            raise ValueError(f'Batch sign-off does not match both independent decisions for {code}')
    out = ["""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Runtime migration • Independent reviews</title>
<style>
body{font:16px/1.55 system-ui,sans-serif;max-width:74rem;margin:auto;color:#132d3a;padding:2rem}
a{color:#045f83;text-underline-offset:.22em}nav a,.refs a{display:inline-block;margin:0 .7em .3em 0}
section{border-top:2px solid #7ba1ac;margin-top:2em;scroll-margin:1em}
article{background:#f4f8fa;padding:1em 1.4em;border-radius:.6em;min-width:0;overflow-wrap:anywhere}
h3{margin:0;font-size:1rem}strong{color:#865011}.blocked{color:#a73216}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(27rem,100%),1fr));gap:1rem}
:target h2{background:#fff2bb}details a{display:block}summary{cursor:pointer}
</style><body id="top">
<nav><a href="session-runtime-migration-status.html#batch-dependency">Migration status</a>
<a href="connect-runtime-edit-plan.html#active-batch">Active batch</a>
<a href="connect-contract-master.html">Contract master</a>
<a href="connect-top-down-validation.html">Validation index</a>
<a href="connect-runtime-batch-reviews.json">Review data</a></nav>
<h1>Independent reviews of the 28 migration items</h1>
<p>December 21 · The two independent reviewers checked all 28 items against the master index.
The latest reviews found blockers on """ + str(len(blocked)) + """ items. Both reviewers approved """ + str(len(approved)) + """ items.
The remaining """ + str(len(batch)-len(blocked)-len(approved)) + """ need more evidence.
Earlier rounds are retained for comparison. Reviewers from the first round later contributed code.
Blocked means a concrete discrepancy was found. Pending means evidence or review remains outstanding.
These findings describe the reviewed code. Use the active batch for current acceptance and regression results.</p>"""]
    for name in ordered:
        review = reviews[name]
        if review['items'].keys() != batch.keys():
            raise ValueError(f'Incomplete review by {name}')
        count = sum(v['verdict'] == 'blocked' for v in review['items'].values())
        signed = sum(v['verdict'] == 'approved' for v in review['items'].values())
        out.append(f'<p><b>{name}</b> · {escape(review["scope"])} · {count} blocked · {len(batch)-count-signed} pending · {signed} approved</p>')
    out.append('<nav>' + ''.join(f'<a href="#{k}">{k}</a>' for k in batch) + '</nav>')
    for code, entry in batch.items():
        out.append(f'<section id="{code}"><h2><a href="connect-runtime-edit-plan.html#batch-{code}">{code}</a> · '
                   f'{escape(entry["title"])}</h2><div class="grid">')
        for name in ordered:
            reviewer = reviews[name]
            if name == rounds[1][0]:
                out.append('</div><details><summary>Earlier review rounds</summary><div class="grid">')
            item = reviewer['items'][code]
            verdict = item['verdict']
            if verdict not in ('pending', 'blocked', 'approved') or code not in item['refs'] or not item['paths']:
                raise ValueError(f'Invalid review for {code}')
            if verdict == 'approved':
                authors = {a.strip().casefold() for a in entry['implementation'].split(',')}
                if name.casefold() in authors or not set(entry['checks']) <= set(item['refs']):
                    raise ValueError(f'Authorship or evidence mismatch for {code} by {name}')
                if name in current and any(index[k]['status'] != 'Passed' for k in entry['checks']):
                    raise ValueError(f'Missing current regression results for {code}')
            if not item['finding'].strip() or not item['next'].strip():
                raise ValueError(f'Missing findings for {code}')
            out.append(f'<article><h3>{name} · <strong class="{verdict}">{verdict}</strong></h3>'
                       f'<p>{escape(item["finding"])}</p><p><b>Follow-up</b> {escape(item["next"])}</p><div class="refs">')
            for key in item['refs']:
                record = index[key]
                page = record['page']
                if not (DOC / page.split('#')[0]).is_file():
                    raise ValueError(f'Missing index page for {key}')
                out.append(f'<a href="{escape(page)}" title="{escape(record["title"])}">{key}</a>')
            out.append('</div><details><summary>Reviewed files</summary>')
            for path in item['paths']:
                if not (ROOT / path).is_file() or ROOT not in (ROOT / path).resolve().parents:
                    raise ValueError(f'Missing source for {code} at {path}')
                out.append(f'<a href="../../{escape(path)}">{escape(path)}</a>')
            out.append('</details></article>')
        out.append('</div></details><a href="#top">All items</a></section>')
    return '\n'.join(out + ['</body></html>', ''])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true')
    args = parser.parse_args()
    target = DOC / (STEM + '.html')
    rendered = render()
    if args.write:
        target.write_text(rendered)
    if target.read_text() != rendered:
        raise SystemExit(f'Run {Path(__file__).name} --write')
    print('28 migration items × 2 independent reviews linked. No behavior acceptance inferred.')
