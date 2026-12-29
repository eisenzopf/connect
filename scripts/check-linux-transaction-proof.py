#!/usr/bin/env python3
"""Reconcile Linux proof obligations with the released TX/JRN/CO-R numbers.

This overlay has no promotion path. A future reviewed receipt verifier must
bind runs to their exact candidate and scope before any row can close.
"""
import argparse
import csv
import hashlib
import json
import re
import runpy
from copy import deepcopy
from html import escape
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEV = ROOT / 'docs/developer'
OUTPUT = ROOT / 'docs/releases/v0.1.1-linux-transactions'
LEDGER = runpy.run_path(str(ROOT / 'scripts/check-transaction-ledger.py'))
require = LEDGER['require']
fingerprint = LEDGER['MASTER']['fingerprint']

LIMITS = dict(resident_sql_reads=0, transient_writes=0, replay_writes=0, idle_probes=0,
              max_data_writes_per_append=2, max_fresh_precommit_checks=1)
METRICS = {
    'Scope': 'Linux ARM64 source commit, dependencies, profile, program, selector, transport, duration, load, '
             'concurrent Sessions, talkers, recipients, operations, payload size and partition skew.',
    'Trace': 'Correlate the contract, action, SDK path, actual YAML decisions, handler, owner, original, '
             'receipt, append IDs, output and replay. Include helper and worker connections.',
    'OPS-009': 'Per append and for the full request record Sessions, recipients, append count, SQL reads, '
               'writes, controls, changed rows, trigger calls and body statements, SQLite VM steps and elapsed time. '
               'Separate cold reads, append integrity, protected object IO and startup. Count shared child appends once.',
    'Runtime': 'Record lock wait, queue depth, CPU, memory, allocations, owner turns, channel hops and wakeups. '
               'Reject live domain SQL reads, writes outside the journal, repeated effects, idle probes and lost wakeups.',
    'Load': 'Compare matching baseline and candidate runs. Vary independent Sessions and one hot conversation. '
            'Sweep 0, 1, 32 and 4,096 recipients where applicable and reject overflow atomically. Record throughput, '
            'p50, p95, p99, worst latency and refusals under skew, slow consumption and writer saturation.',
    'Failures': 'Exercise success, refusal, immediate revocation, saturation, rollback, lost acknowledgments, '
                'crash before each checkpoint and recovery on each supported path. Preserve skipped and failed runs.',
    'Review': 'Retain exact evidence references and digests. Two independent reviewers check semantics and '
              'adversarial cases. Keep the original check IDs. Matrix and provider runs require separate authorization.',
}


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), 'Duplicate key')
    return obj


def inputs():
    data = LEDGER['inputs']()
    for key, stem in [('audit', 'runtime-contract-audit'), ('ids', 'validation-ids'),
                      ('journal', 'journal-checkpoints'), ('plan', 'runtime-edits'),
                      ('expected', 'action-expectations'), ('ledger', 'orchestration-state-machine-plan')]:
        data[key] = json.loads((DEV / f'connect-{stem}.json').read_text(), object_pairs_hook=unique)
    source = (DEV / 'session-runtime-transactions.html').read_text()
    raw = re.search(r'<script type="application/json" id="map">(.*?)</script>', source, re.S)
    data['tx'] = json.loads(raw[1], object_pairs_hook=unique)['tx']
    with (DEV / 'connect-top-down-validation.csv').open(newline='') as stream:
        data['index'] = unique([(r['code'], dict(page=r['page'], original=r['original'], kind=r['kind'],
                                               title=r['title'], status=r['status'],
                                               links=json.loads(r['relationships'], object_pairs_hook=unique)))
                                for r in csv.DictReader(stream)
                                if r['code'].startswith(('JRN-', 'TX-', 'SDK-', 'CO-R', 'YAML-'))])
    return data


def examples(linux):
    # The two samples are ledger fixtures. Never infer an ingress result
    # or allow a new sample to inherit a historical source attribution.
    sample = linux.partition('At `897b95ca4`')[2].partition('\n## ')[0].strip()
    require(hashlib.sha256(sample.encode()).hexdigest() ==
            '25b385f770c59b0d5ca08bbbf428c2bd3bb037b6af1ea1a6121c30d4008e2421',
            'Review changed Linux writer evidence')
    rows = [[c.strip() for c in line.strip('|').split('|')]
            for line in sample.splitlines() if line.startswith('| ')]
    result = {}
    for tx, code, label in [('TX-005', 'JRN-011', 'Device ready'), ('TX-009', 'JRN-066', 'Native move')]:
        total, = [r for r in rows if r[0].startswith('[' + tx + ']')]
        result[code] = dict(source='897b95ca4', scope='Linux writer fixture', sessions=1, recipients=1,
                            appends=int(total[1]), writes=int(total[2]), rows=int(total[3]),
                            controls=int(total[4]), vm_steps=int(total[5]), elapsed_ms=float(total[6].split()[0]),
                            samples=[dict(step=r[1], reads=0, writes=int(r[2]), rows=int(r[3]), triggers=0,
                                          trigger_statements=0, vm_steps=int(r[4]), elapsed_us=float(r[5]))
                                     for r in rows if r[0] == label])
    return result


def collect(data):
    ids, plan, index = data['ids'], data['plan'], data['index']
    ledger, expected = data['ledger'], data['expected']
    require(fingerprint(expected) == ledger['runtime_contract_review']['validation_requirements_sha256']
            and fingerprint(data['journal']) == expected['journal_sha256']
            and fingerprint(data['tx']) == expected['transactions_sha256'], 'Reviewed scope changed')
    require(plan['limits'] == LIMITS and data['journal']['max_writes_per_append'] == 2, 'Budget changed')
    LEDGER['compare'](**{k: data[k] for k in ('review', 'audit', 'ids', 'journal', 'owners', 'inventory', 'linux')})
    historical = examples(data['linux'])
    ids_by_key = unique([(name, f'{prefix}-{n:03}') for prefix in ('TX', 'JRN', 'SDK', 'YAML')
                         for n, name in enumerate(ids[prefix], 1)])
    audit = data['audit']
    require(audit['product'] == '950e310f6361258d22dd73e2de8d0ff08b4a01cb', 'Historical audit changed')
    cases = {}
    for req in ledger['verification']['requirements']:
        rid = req['id']
        pair = req['test_cases']
        require(rid not in cases and len(pair) == 2 and {c['kind'] for c in pair} == {'positive', 'counterexample'}
                and index[rid]['links']['Test cases'] == [c['id'] for c in pair], 'Case pair ' + rid)
        cases[rid] = {c['id']: c['expectation'] for c in pair}
        require(all(text and index[code]['title'] == text and index[code]['page'] == 'validation/proof.html#' + code
                    for code, text in cases[rid].items()), 'Missing proof ' + rid)
    for code, item in index.items():
        if code.startswith('CO-R'):
            continue
        section = {'TX': 'storage', 'JRN': 'storage', 'SDK': 'sdk', 'YAML': 'rules'}[code.split('-')[0]]
        require(item['page'] == f'validation/{section}.html#{code}', 'Unexpected link ' + code)
    shared = expected['shared_requirements']
    used, seen, rows = set(), set(), {}
    for key, title, _, numbers, *_ in data['tx']:
        tx = ids_by_key['TX/' + key]
        entry = index[tx]
        links = entry['links']
        finding = audit['transactions'][key]
        edit = plan['transactions'][key]
        status = finding['status']
        require(status in ('conflict', 'partial') and entry['status'] == status.title()
                and entry['original'] == 'TX/' + key and entry['title'] == title, 'Audit mismatch ' + tx)
        reqs = ['CO-R' + i.zfill(3) for i in numbers.split()]
        sdk = [ids_by_key['SDK/' + name] for name, m in expected['methods'].items() if m['flow'] == key]
        rules = links.get('YAML v3', [])
        require(sorted(sdk) == sorted(links.get('SDK method', []))
                and sorted(reqs) == sorted(links['Requirement']), 'Contract links ' + tx)
        reverse_rules = [k for k, item in index.items() if item['kind'] == 'YAML v3'
                         and tx in item['links'].get('Transaction scope', [])]
        require(sorted(rules) == sorted(reverse_rules), 'Selector scope ' + tx)
        for code in sdk + reqs + rules:
            item = index[code]
            reverse = 'Primary transaction' if code in sdk else 'Transaction scope'
            require(tx in item['links'][reverse] and (code in reqs or ids_by_key[item['original']] == code)
                    and (code not in rules or item['kind'] == 'YAML v3'), 'Reverse link ' + code)
        used.update(reqs)
        branches = {}
        for variant in data['journal']['flows'][key]['variants']:
            jrn = ids_by_key['Journal/' + key + '/' + variant['id']]
            require(jrn not in seen and index[jrn]['links']['Transaction'] == [tx]
                    and index[jrn]['title'] == variant['branch'], 'Wrong journal owner ' + jrn)
            seen.add(jrn)
            steps = [dict(phase=p['phase'], fact=p['fact'], writes=1 + int(p['addressed']))
                     for p in variant['checkpoints']]
            branches[jrn] = dict(branch=variant['branch'], scope=variant['scope'], checkpoints=steps)
            if jrn in historical:
                branches[jrn]['historical_writer_only'] = historical[jrn]
        require(list(branches) == links['Journal paths'], 'Missing journal path ' + tx)
        proposed = {k: edit[k] for k in ('positive', 'negative', 'recovery')}
        require(all(v.strip() for v in [*proposed.values(), finding['verify']]), 'Missing scenario ' + tx)
        rows[tx] = dict(title=title, flow=key, owner=edit['owner'], historical_status=status,
                        linux_status='Open', verified_receipts=[], audit_challenge=finding['verify'],
                        proposed_checks=proposed, requirements=reqs, sdk=sdk, active_selectors=rules,
                        metric_groups=list(METRICS), journal=branches)
    require(len(rows) == 27 and len(seen) == 67 and len(cases) == 63
            and set(cases) - used == set(shared), 'Incomplete review scope')
    return dict(historical_product=audit['product'], historical_profile=audit['profile'],
                scope='Linux ARM64 evidence requirements only', limits=LIMITS, metrics=METRICS,
                shared_requirements=shared, required_cases=cases, transactions=rows)


def render(register, index):
    def link(code):
        return f'<a href="../developer/{escape(index[code]["page"])}">{escape(code)}</a>'

    def pairs(reqs):
        return ' · '.join(link(rid) + ' (' + ', '.join(link(case) for case in register['required_cases'][rid])
                          + ')' for rid in reqs)

    def definitions(items):
        return '<dl>' + ''.join(f'<dt>{escape(k)}</dt><dd>{escape(v)}</dd>'
                                for k, v in items.items()) + '</dl>'

    out = ['''<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Connect v0.1.1 · Linux transaction evidence</title>
<style>
body{margin:auto;max-width:72rem;padding:2vw 4vw;color:#183245;background:#f7f9fb;font:16px/1.55 system-ui}
a{color:#005a8a;text-underline-offset:.18em}nav a,td a,summary{font-weight:600}
nav,article,section{padding:1rem 1.4rem;margin:1rem 0;background:white;border:1px solid #d1dfe8;border-radius:.55rem}
h1,h2,h3{line-height:1.25}h1{font-size:clamp(1.9rem,5vw,3.1rem);max-width:24em}
h2{margin-top:.4rem}table{border-collapse:collapse;width:100%;text-align:left}
th,td{vertical-align:top;padding:.55rem .3rem;border-bottom:1px solid #d1dfe8}
th{background:#e8f1f5}td a{white-space:nowrap}dt{font-weight:650}dd{margin:0 0 .6rem}
summary{cursor:pointer;color:#005a8a}details{margin:.8rem 0}.scroll{overflow-x:auto}
small{color:#436079}span{color:#834600;font-weight:700}
@media(min-width:680px){dl{display:grid;grid-template-columns:9rem 1fr;gap:.3rem}}
</style>
<header id="top"><small>Connect v0.1.1 · Ubuntu ARM64</small><h1>Linux transaction evidence</h1>
<p><strong>27 open transactions · 67 journal paths · 0 fully qualified</strong></p>
<p>The historical audit at <code>950e310f6</code> describes macOS. This register preserves its findings
and lists what Linux reviewers still need. Two writer fixtures have scoped measurements.
No complete Linux transaction receipt has been accepted here.</p>
<p><a href="v0.1.1.md">Release record</a> · <a href="../developer/connect-contract-master.html">Contract master</a>
· <a href="../developer/connect-top-down-validation.html">Validation index</a>
· <a href="v0.1.1-linux-transactions.json">Machine-readable register</a>
· <a href="../../scripts/check-linux-transaction-proof.py">Generator and checks</a></p></header>
<nav id="index"><h2>Transaction index</h2>
<p>Each path has its own write budget. A plus sign separates appends. A zero means no append.
Compare alternatives separately. Count a shared checkpoint once.</p>
<div class="scroll"><table><thead><tr><th>Transaction</th><th>Historical finding</th>
<th>Journal paths</th><th>Linux</th></tr></thead><tbody>''']
    rows = register['transactions']
    for tx, row in rows.items():
        paths = ' '.join(f'<a href="#{code}">{code}</a>' for code in row['journal'])
        out.append(f'<tr><td><a href="#{tx}">{tx}</a> {escape(row["title"])}</td>'
                   f'<td>{row["historical_status"].title()}</td><td>{paths}</td><td><span>Open</span></td></tr>')
    out.append('''</tbody></table></div></nav>
<section id="metrics"><h2>Evidence required for each transaction</h2>
<p>Use the <a href="../../contracts/connect-operations.md#L372">operation contract</a> and
<a href="../developer/connect-runtime-edit-plan.html#proof">common acceptance checks</a>.
Use Rust for live state. Allow at most one fresh precommit authorization check and two data
writes per append including trigger work. Exact replay and transient operations must make zero writes.</p>''')
    out.append(definitions(register['metrics']))
    out.append('<details><summary>Shared requirements and their positive and counterexample cases</summary>'
               f'<p>{pairs(register["shared_requirements"])}</p></details></section>')
    for tx, row in rows.items():
        out.append(f'<article id="{tx}"><small><span>Open</span> · {link(tx)} · '
                   f'<a href="#index">Index</a> · <a href="#metrics">Required metrics</a> · '
                   f'<a href="../developer/connect-runtime-contract-audit.html#{row["flow"]}">Historical assessment</a>'
                   f'</small><h2>{tx} · {escape(row["title"])}</h2><p>{escape(row["owner"])}</p>'
                   f'<h3>Audit challenge</h3><p>{escape(row["audit_challenge"])}</p>'
                   '<h3>Proposed checks</h3>')
        out.append(definitions({k.title(): v for k, v in row['proposed_checks'].items()}))
        out.append('<h3>Journal paths and planned writes</h3><div class="scroll"><table><thead>'
                   '<tr><th>Path</th><th>Branch</th><th>Writes per append</th></tr></thead><tbody>')
        for code, branch in row['journal'].items():
            costs = ' + '.join(str(step['writes']) for step in branch['checkpoints']) or '0'
            out.append(f'<tr id="{code}"><td>{link(code)}</td><td>{escape(branch["branch"])}'
                       f' <small>({escape(branch["scope"])})</small></td><td>{costs}</td></tr>')
        out.append('</tbody></table></div>')
        for code, branch in row['journal'].items():
            result = branch.get('historical_writer_only')
            if result:
                out.append(f'<p><strong>{code} · writer fixture only.</strong> At <code>{result["source"]}</code>, '
                           f'one Session and one recipient used {result["appends"]} appends, {result["writes"]} writes, '
                           f'{result["controls"]} controls and {result["vm_steps"]} VM steps in {result["elapsed_ms"]:.3f} ms. '
                           '<a href="v0.1.1.md#linux-development-measurements">Per-append measurements</a> '
                           'exclude real server ingress and live media.</p>')
        if row['sdk']:
            out.append('<p>Primary SDK methods · ' + ' · '.join(link(k) + ' ' + escape(index[k]['original'][4:])
                                                               for k in row['sdk']) + '</p>')
        out.append('<details><summary>Requirements and paired cases</summary>'
                   f'<p>{pairs(row["requirements"])}</p></details>')
        if row['active_selectors']:
            out.append('<details><summary>Active YAML scope</summary><ul>')
            out.extend(f'<li>{link(code)} {escape(index[code]["original"])}</li>' for code in row['active_selectors'])
            out.append('</ul></details>')
        out.append('</article>')
    out.append('<footer><a href="#top">Back to top</a></footer></html>')
    return '\n'.join(out) + '\n'


def self_test(data):
    for damage in (
        lambda d: d['plan']['limits'].update(max_data_writes_per_append=3),
        lambda d: d['audit']['transactions']['offer'].update(status='qualified'),
        lambda d: d['plan']['transactions']['reply'].update(recovery=''),
        lambda d: d['audit']['transactions']['admin'].update(verify=''),
        lambda d: d['index']['TX-009']['links']['Journal paths'].remove('JRN-066'),
        lambda d: d['index']['JRN-011']['links'].update(Transaction=['TX-009']),
        lambda d: d['index']['TX-001']['links']['SDK method'].clear(),
        lambda d: d['index']['CO-R007']['links']['Test cases'].pop(),
        lambda d: d['index']['CO-R007-N'].update(title='weaker condition'),
        lambda d: d['index']['JRN-001'].update(page='validation/storage.html#JRN-002'),
        lambda d: d['index']['TX-009']['links']['YAML v3'].pop(),
        lambda d: d['journal']['flows']['recovery']['variants'].pop(),
        lambda d: d.update(linux=d['linux'].replace('2.580 ms', '2.581 ms')),
    ):
        altered = deepcopy(data)
        damage(altered)
        try:
            collect(altered)
        except ValueError:
            continue
        raise AssertionError('Accepted altered scope or evidence')
    print('Rejected 13 policy, case, scope and measurement mutations.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write', action='store_true', help='regenerate only the Linux register')
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    data = inputs()
    register = collect(data)
    if args.self_test:
        self_test(data)
    for suffix, text in [('json', json.dumps(register, indent=2, ensure_ascii=False) + '\n'),
                         ('html', render(register, data['index']))]:
        path = Path(f'{OUTPUT}.{suffix}')
        if args.write:
            path.write_text(text)
        require(path.read_text() == text, 'Review stale register before --write: ' + path.name)
    print('27 TX open, 67 JRN paths, 63 paired requirements, two historical writer fixtures. '
          'No behavior tested or qualified.')


if __name__ == '__main__':
    main()
