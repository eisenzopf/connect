#!/usr/bin/env python3
"""Check the edit plan against the numbered validation graph and checkpoint inventory."""
import argparse
import copy
import hashlib
import html
import json
import re
from collections import Counter, defaultdict
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
OUTPUT = DOC / 'connect-runtime-edit-plan.html'
TEMPLATE = ROOT / 'scripts/runtime-edit-plan-template.html'
esc = html.escape


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), 'Duplicate input key')
    return result


def read(stem):
    return json.loads((DOC / f'connect-{stem}.json').read_text(), object_pairs_hook=unique)


def inputs():
    source = (DOC / 'validation/items.js').read_text()
    index = json.loads(source[source.index('{'):-2], object_pairs_hook=unique)
    return dict(index=index, edits=read('runtime-edits'), review=read('transaction-review')['groups'],
                audit=read('runtime-contract-audit')['transactions'], gaps=read('contract-gaps'),
                journal=read('journal-checkpoints')['flows'], ids=read('validation-ids')['JRN'])


@lru_cache(None)
def length(path):
    file = (ROOT / path).resolve()
    require(ROOT in file.parents and file.is_file(), f'Unknown source {path}')
    return len(file.read_text().splitlines())


def source(ref):
    path, _, number = ref.partition(':')
    require(0 < int(number or '1') <= length(path), f'Stale reference {ref}')
    fragment = '#L' + number if number else ''
    return f'<a href="../../{esc(path)}{fragment}">{esc(ref)}</a>'


def files(refs):
    return '<div class="files">' + ' · '.join(source(r) for r in dict.fromkeys(refs)) + '</div>'


def table(head, rows):
    return ('<table><thead><tr>' + ''.join(f'<th scope="col">{h}</th>' for h in head)
            + '</tr></thead><tbody>' + '\n'.join(rows) + '</tbody></table>')


def row(*cells, attrs=''):
    return f'<tr{attrs}>' + ''.join(f'<td>{c}</td>' for c in cells) + '</tr>'


def details(title, body):
    return f'<details><summary>{esc(title)}</summary>{body}</details>'


def link(code, label=''):
    return f'<a class="ref" href="#{code}">{esc(label or code)}</a>'


def codes(index, kind):
    return {k for k, v in index.items() if v['kind'] == kind}


def complete(obj, fields, where):
    for key in fields.split():
        require(isinstance(obj.get(key), str) and obj[key].strip(), f'{where} missing {key}')


# This is a review baseline, independent of the proposed changes in the JSON.
STAGES = {
    'EDIT-04': 'identity recovery read',
    'EDIT-05': 'transport notice',
    'EDIT-06': 'invite reply end room member history',
    'EDIT-07': 'decision change control offer repair signal replace consult handoff select external',
    'EDIT-08': 'message receipt file chunk admin',
}
REQUIRED_WAITS = {
    'Operation status', 'Native authority and media', 'Assistant adapter', 'Managed Rust reader',
    'Browser catch-up', 'Node readers', 'Python readers', 'Native media admission',
    'Browser operation status', 'Managed incoming and cancellation', 'Idle conversation',
    'Provider calls and jobs',
}


def reverse_links(index, owners, relation, kinds):
    reverse = defaultdict(set)
    for code, item in index.items():
        if item['kind'] in kinds:
            for owner in item['links'].get(relation, []):
                reverse[owner, item['kind']].add(code)
    for owner in owners:
        for kind in kinds:
            entries = index[owner]['links'].get(kind, [])
            require(len(entries) == len(set(entries)) and set(entries) == reverse[owner, kind],
                    f'{owner} inconsistent {kind} reverse links')


def validate(index, edits, review, audit, gaps, journal, ids):
    tx = {v['original'].removeprefix('TX/'): k for k, v in index.items() if v['kind'] == 'Transaction'}
    require(edits['version'] == 1 and len(tx) == 27 and len(ids) == len(set(ids)) == 65,
            'Review transaction and checkpoint inventory')
    require(set(tx) == set(edits['transactions']) == set(review) == set(audit) == set(journal),
            'Transaction coverage differs from master')
    checkpoint_file = read('journal-checkpoints')
    checkpoint_file['flows'] = journal
    digest = hashlib.sha256(json.dumps(checkpoint_file, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    require(digest == read('action-expectations')['journal_sha256'], 'Checkpoint ordering or facts changed')
    require(edits['limits'] == dict(resident_sql_reads=0, transient_writes=0, replay_writes=0, idle_probes=0,
                                   max_data_writes_per_append=2, max_fresh_precommit_checks=1)
            and all(type(v) is int for v in edits['limits'].values())
            and checkpoint_file['max_writes_per_append'] == 2, 'Live or durable budget changed')
    require(set(edits['journal_reads']) == {'history', 'catch-up', 'recovery', 'cold original',
                                           'uncertain original', 'append integrity'}, 'Review SQL read exceptions')
    reverse_links(index, tx.values(), 'Transaction scope',
                  {'Action', 'Requirement', 'Contract section', 'YAML v3', 'Wire', 'Gap',
                   'SQL table', 'UCTP clause', 'OpenAPI operation'})
    reverse_links(index, codes(index, 'SDK method'), 'SDK route',
                  {v['kind'] for v in index.values() if v['kind'].startswith('Call · ')})
    prior = set()
    for code, step in edits['steps'].items():
        complete(step, 'title change proof', code)
        require(set(step['after']) <= prior and step['sources'], f'{code} depends on a later or missing edit')
        require(step['after'] or not prior, f'Disconnected edit {code}')
        prior.add(code)
    require(prior == {f'EDIT-{i:02}' for i in range(1, 10)}, 'Missing edit stage')
    needed = {'EDIT-09'}
    for code, step in reversed(list(edits['steps'].items())):
        if code in needed:
            needed.update(step['after'])
    require(needed == prior, 'Cutover bypasses a prerequisite')
    require({'EDIT-03', 'EDIT-04', 'EDIT-05'} <= set(edits['steps']['EDIT-06']['after'])
            and 'EDIT-06' in edits['steps']['EDIT-07']['after']
            and 'EDIT-07' in edits['steps']['EDIT-08']['after'], 'Missing cutover prerequisite')
    areas = {w['area'] for w in edits['waits']}
    require(len(areas) == len(edits['waits']) and REQUIRED_WAITS <= areas, 'Missing wait inventory')
    for wait in edits['waits']:
        complete(wait, 'area edit', 'wait')
        require(wait['sources'], 'Wait needs a concrete source')
    seen = set()
    cases = set()
    for key, code in tx.items():
        task = edits['transactions'][key]
        complete(task, 'stage owner edit retire positive negative recovery', code)
        require(key in STAGES.get(task['stage'], '').split(), f'Review owner dependencies for {key}')
        for label in ('positive', 'negative', 'recovery'):
            name = task[label].split()[0]
            require(name not in cases and re.fullmatch(r'[a-z][a-z0-9_]+', name), f'Invalid test name {name}')
            cases.add(name)
        links = index[code]['links']
        require(links.get('Requirement') and set(links['Review applicability']) == codes(index, 'Runtime obligation'),
                f'Incomplete obligations for {key}')
        complete(review[key]['authority'], 'model contract yaml', key)
        require(review[key]['authority']['contracts'] and audit[key]['refs'], f'Incomplete sources for {key}')
        expected = []
        for n, branch in enumerate(journal[key]['variants']):
            complete(branch, 'id branch why', code)
            original = 'Journal/' + key + '/' + branch['id']
            jcode = f'JRN-{ids.index(original) + 1:03}'
            require(jcode not in seen and index[jcode]['links']['Transaction'] == [code],
                    f'Wrong reverse checkpoint {original}')
            require(index[jcode]['source'].endswith(f'/flows/{key}/variants/{n}'), f'Wrong variant {original}')
            seen.add(jcode)
            expected.append(jcode)
            for check in branch['checkpoints']:
                complete(check, 'phase fact', original)
                require(type(check['addressed']) is bool and set(check) == {'phase', 'fact', 'addressed'},
                        f'Unexpected write or addressing rule {original}')
            require(branch['scope'] in {'command', 'profile', 'segment', 'child', 'event'},
                    f'Invalid scope for {original}')
            require(index[jcode]['status'] == cost(branch), f'Master checkpoint mismatch {jcode}')
        require(expected == links['Journal paths'], f'Missing or reordered journal path {code}')
    require(seen == codes(index, 'Journal path'), 'Missing checkpoint')
    for kind, relation in [('Action', 'Action'), ('Wire', 'Wire'), ('SDK method', 'SDK method'),
                           ('YAML v3', 'YAML v3'), ('Gap', 'Gap')]:
        mapped = [k for code in tx.values() for k in index[code]['links'].get(relation, [])]
        require(set(mapped) == codes(index, kind), f'Incomplete {relation} coverage')
        if kind == 'SDK method':
            require(len(mapped) == 28, 'A shared SDK method needs exactly one primary transaction')
    for key, code in tx.items():
        for sdk in index[code]['links'].get('SDK method', []):
            links = index[sdk]['links']
            require(links['Primary transaction'] == [code], f'Wrong reverse method {sdk}')
            require(all(index[k]['links'].get('SDK method') == [sdk] for k in links['SDK implementation']),
                    f'Binding points to the wrong method {sdk}')
            require(links.get('Call · service') and links.get('Call · client'), f'Incomplete SDK chain {sdk}')
            bindings = [index[k]['source'].split(':')[0] for k in links['SDK implementation']]
            require(len(bindings) == 4 and all(sum(token in ref for ref in bindings) == 1
                    for token in ['crates/connect-client/', 'sdk/typescript/src/node_', 'sdk/typescript/src/browser_', 'sdk/python/']),
                    f'Missing binding for {sdk}')
    require(len(gaps) == len(codes(index, 'Gap')) and {g['id'] for g in gaps} == codes(index, 'Gap'),
            'Findings differ from the master register')
    for g in gaps:
        complete(g, 'first alignment review title', g['id'])
        expected = {tx[key] for key in g['flows']}
        require(expected and expected == set(index[g['id']]['links']['Transaction scope']),
                f'Finding scope mismatch {g["id"]}')
    proofs = set()
    for req in codes(index, 'Requirement'):
        pair = index[req]['links']['Test cases']
        require(set(pair) == {req + '-P', req + '-N'} and all(index[k]['links']['Requirement'] == [req]
                for k in pair), f'Incomplete counterexample pair {req}')
        proofs.update(pair)
    require(proofs == codes(index, 'Positive') | codes(index, 'Counterexample'), 'Orphan proof')
    return tx


def writes(branch):
    return sum(1 + int(check['addressed']) for check in branch['checkpoints'])


def cost(branch):
    return f'{len(branch["checkpoints"])} appends · {writes(branch)} writes planned'


def spread(values):
    lo, hi = min(values), max(values)
    return str(lo) if lo == hi else f'{lo}–{hi}'


def render(index, edits, review, audit, gaps, journal, ids):
    tx = validate(index, edits, review, audit, gaps, journal, ids)

    def ref(code, long=False):
        item = index[code]
        label = ' ' + esc(item['title']) if long else ''
        return (f'<a class="ref" href="validation/{item["page"]}.html#{code}" title="{esc(item["title"])}">'
                f'<code>{code}</code>{label}</a>')

    def refs(keys, long=False):
        return ''.join(ref(code, long) for code in dict.fromkeys(keys))

    def group(label, keys, long=False):
        return f'<h4>{esc(label)}</h4>' + refs(keys, long) if keys else ''

    def requirements(keys):
        return ''.join('<p>' + ref(req, True) + ' ' + ''.join(
            ref(c) + ' ' + esc(index[c]['status']) + ' ' for c in index[req]['links']['Test cases'])
            + '</p>' for req in sorted(keys))

    common = codes(index, 'Requirement').difference(*(index[code]['links']['Requirement'] for code in tx.values()))
    shared = details('Shared requirements for cross-cutting review', requirements(common))
    shared += details('Runtime obligations for all transactions', refs(sorted(codes(index, 'Runtime obligation')), True))
    stages = []
    for code, step in edits['steps'].items():
        family = [tx[k] for k, v in edits['transactions'].items() if v['stage'] == code]
        after = ' '.join(link(a) for a in step['after'])
        scope = ''.join(link(k) for k in family) or 'All transaction groups'
        stages.append(f'<article id="{code}"><div class="line">{code}</div><h3>{esc(step["title"])}</h3>'
                      f'<p>Depends on {after or "the approved model and contracts"} · {scope}</p>'
                      f'<p>{esc(step["change"])}</p><p><b>Verify</b> · {esc(step["proof"])}</p>'
                      f'{files(step["sources"])}</article>')
    waiting = table(['Wait site', 'Required replacement'], [
        row(esc(w['area']), esc(w['edit']) + files(w['sources'])) for w in edits['waits']])
    gap_rows = []
    active = {g['id']: g['priority'] for g in gaps if not g.get('source_corrected')}
    for g in sorted(gaps, key=lambda g: (g['id'] not in active, g['priority'], g['id'])):
        c = g['id']
        tag = 'p1' if active.get(c) == 1 else ''
        gap_rows.append(row(ref(c) + f'<small class="{tag}">{esc(index[c]["status"])}</small>',
                            f'<b>{esc(g["title"])}</b><p>{esc(g["first"])} · {esc(g["alignment"])}</p>'
                            + details('Required check', esc(g['review'])),
                            ''.join(link(tx[k]) for k in g['flows']), attrs=f' id="{c}"'))
    rows, cards = [], []
    for key, code in sorted(tx.items(), key=lambda t: t[1]):
        item = index[code]
        links = item['links']
        task = edits['transactions'][key]
        rev = review[key]
        auth = rev['authority']
        branches = journal[key]['variants']
        title = item['title']
        p1 = [g for g in links.get('Gap', []) if active.get(g) == 1]
        marker = f'<small class="p1">{len(p1)} open P1</small>' if p1 else ''
        search = ' '.join([code, key, title, task['stage'], task['owner'],
                           *(c for group_ids in links.values() for c in group_ids),
                           *(index[k]['original'] for k in links.get('SDK method', []))]).lower()
        commands = [b for b in branches if b['scope'] == 'command']
        extra = len(branches) - len(commands)
        extra_note = f'<small>+ {extra} related paths below</small>' if extra else ''
        rows.append(row(link(code, code + ' · ' + title) + marker, link(task['stage']),
                        f'{spread([len(b["checkpoints"]) for b in commands])} appends'
                        f'<small>{spread([writes(b) for b in commands])} data writes</small>' + extra_note,
                        esc(rev['saving']), attrs=f' data-search="{esc(search)}"'))
        actions = links.get('Action', [])
        scope = (group('Nouns', [n for a in actions for n in index[a]['links']['Noun']], True)
                 + group('Actions', actions, True) + group('UCTP clauses', links.get('UCTP clause', []))
                 + group('Wire types', links.get('Wire', [])) + group('OpenAPI', links.get('OpenAPI operation', []))
                 + group('Contract sections', links.get('Contract section', []))
                 + files(auth['contracts']) + '<h4>YAML v3 boundary</h4><p>' + esc(auth['yaml']) + '</p>'
                 + refs(links.get('YAML v3', []), True) + requirements(links['Requirement']))
        methods = []
        for sdk in links.get('SDK method', []):
            name = index[sdk]['original'].removeprefix('SDK/')
            methods.append('<p>' + ref(sdk, True) + f' <a href="connect-contract-master.html#route={esc(name)}">'
                           'Walk the call path</a></p>' + refs(index[sdk]['links']['SDK implementation'], True))
        routes = ''.join(methods) or '<p>Supporting or lower-level path. No primary shared SDK method.</p>'
        routes += (group('Reviewed source functions', links.get('Source function', []), True)
                   + group('SQL inventory to inspect', links.get('SQL table', []), True)
                   + files(rev['refs'] + audit[key]['refs']))
        paths = []
        for branch, jid in zip(branches, links['Journal paths']):
            checks = branch['checkpoints']
            steps = ''.join(f'<li><b>{esc(c["phase"])} · {1 + int(c["addressed"])} INSERT'
                            + ('s' if c['addressed'] else '') + '</b> · ' + esc(c['fact']) + '</li>' for c in checks)
            body = (f'<p>{ref(jid)} {esc(branch["why"])}</p>'
                    + (f'<ol>{steps}</ol>' if steps else '<p>Zero appends and zero data writes.</p>'))
            label = 'checkpoint' if len(checks) == 1 else 'checkpoints'
            unit = 'write' if writes(branch) == 1 else 'writes'
            paths.append(details(f'{branch["scope"].capitalize()} · {branch["branch"]} · '
                                 f'{len(checks)} {label} · {writes(branch)} data {unit}', body))
        tests = ''.join(f'<li><b>{label}</b> · <code>{esc(task[field].split()[0])}</code> '
                        + esc(task[field].split(maxsplit=1)[1]) + '</li>' for field, label in [
                            ('positive', 'Positive'), ('negative', 'Counterexample'), ('recovery', 'Recovery')])
        findings = ''.join(link(g) for g in sorted(links.get('Gap', []), key=lambda g: active.get(g, 9)))
        related = ''.join(link(tx[k], tx[k] + ' · ' + index[tx[k]]['title']) for k in journal[key]['related'])
        cards.append(f'''<article id="{code}">
<div class="meta">{ref(code)} {link(task["stage"])} {marker} <a href="connect-contract-master.html#review={key}">Review the steps</a> · <a href="#transactions">Map</a></div>
<h2>{esc(title)}</h2>
<p><b>{esc(auth["model"])}</b> · {esc(auth["contract"])}</p>
<p><b>Current path</b> · {esc(audit[key]["runtime"])}</p>
<p><b>Rust owner</b> · {esc(task["owner"])}</p>
<p><b>Edits</b> · {esc(task["edit"])}</p>
<p><b>Remove or combine</b> · {esc(task["retire"])}</p>
<p><b>Preserve</b> · {esc(rev["guard"])}</p>
<p>{findings}</p>
{details("Model, contracts, selectors and verification cases", scope)}
{details("SDK bindings, crate functions and current SQL", routes)}
<h3>Durable decisions</h3><p>{esc(journal[key]["live"])}</p>
{''.join(paths)}
<p>Related paths · {related}</p>\n<h3>Proposed regression tests</h3><ul>{tests}</ul>
</article>''')
    status = (f'{len(active)} open findings, including {Counter(active.values())[1]} P1. '
              f'{len(gaps) - len(active)} have source corrections. '
              f'{sum(v["status"] == "Unbound" for v in index.values() if v["kind"] in ("Positive", "Counterexample"))}'
              ' verification cases still lack bindings.')
    fields = dict(status=status, map=table(['Transaction', 'Stage', 'Command only', 'Work to remove or reduce'], rows),
                  common=shared, steps='\n'.join(stages), waits=waiting,
                  gaps=table(['Finding', 'Earliest correction and review', 'Affected transactions'], gap_rows),
                  cards='\n'.join(cards))
    text = TEMPLATE.read_text()
    require(set(re.findall(r'@@(\w+)@@', text)) == set(fields), 'Edit template does not match generator')
    return re.sub(r'@@(\w+)@@', lambda m: fields[m[1]], text)


def self_test(data):
    faults = [
        lambda d: d['edits']['transactions'].pop('invite'),
        lambda d: d['edits']['transactions']['reply'].pop('negative'),
        lambda d: d['edits']['transactions']['read'].update(stage='EDIT-99'),
        lambda d: d['edits']['steps']['EDIT-02'].update(after=['EDIT-09']),
        lambda d: d['journal']['invite']['variants'][0]['checkpoints'][0].update(extra_write=True),
        lambda d: d['index']['TX-001']['links']['Journal paths'].pop(),
        lambda d: d['index']['SDK-001']['links']['SDK implementation'].pop(),
        lambda d: d['index']['CO-R001']['links']['Test cases'].pop(),
        lambda d: d['index']['ALIGN-006']['links']['Transaction scope'].clear(),
        lambda d: d['edits']['waits'].remove(next(w for w in d['edits']['waits'] if w['area'] == 'Node readers')),
        lambda d: d['journal']['room']['variants'][1]['checkpoints'].reverse(),
        lambda d: d['edits']['transactions']['room'].update(stage='EDIT-01'),
        lambda d: d['edits']['steps']['EDIT-08'].update(after=['EDIT-06']),
        lambda d: d['index']['TX-018']['links']['Gap'].remove('ALIGN-006'),
        lambda d: d['index']['SDK-001']['links'].update(
            {'SDK implementation': d['index']['SDK-002']['links']['SDK implementation']}),
        lambda d: d['index']['TX-001']['links'].pop('Contract section'),
        lambda d: d['index']['SDK-001']['links'].pop('Call · service'),
        lambda d: d['edits']['limits'].update(resident_sql_reads=1),
        lambda d: d['edits']['limits'].update(idle_probes=1),
        lambda d: d['edits']['journal_reads'].append('live authority'),
    ]
    for n, fault in enumerate(faults, 1):
        damaged = copy.deepcopy(data)
        fault(damaged)
        try:
            validate(**damaged)
        except ValueError:
            continue
        raise ValueError(f'Accepted broken relationship {n}')
    print(f'Rejected {len(faults)} broken edit and evidence mappings.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true')
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    data = inputs()
    rendered = render(**data)
    if args.self_test:
        self_test(data)
    if args.write:
        OUTPUT.write_text(rendered)
    require(OUTPUT.read_text() == rendered, 'Refresh the edit plan with --write after review')
    print('27 transactions, 65 paths, 28 shared SDK routes, 81 proposed tests. Structural checks only.')
