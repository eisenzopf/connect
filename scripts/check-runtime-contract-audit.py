#!/usr/bin/env python3
"""Check source coverage and render the December runtime audit. Never qualify product behavior."""
import argparse
from collections import Counter, defaultdict
from functools import lru_cache
from hashlib import sha256
from html import escape
import json
from pathlib import Path
import re
import runpy
import subprocess

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / "docs/developer"
NAME = "connect-runtime-contract-audit"


def require(test, why):
    if not test:
        raise ValueError(why)


def read(path):
    return json.loads((ROOT / path).read_text())


def digest(path):
    return sha256((ROOT / path).read_bytes()).hexdigest()


def exact(got, expected, title):
    left, right = Counter(got), Counter(expected)
    require(left == right, f"{title} missing {right-left}, unexpected {left-right}")


@lru_cache(None)
def lines(path):
    require(not Path(path).is_absolute() and '..' not in Path(path).parts, path)
    return (ROOT / path).read_text().splitlines()


def ref(target, label=None):
    name, sep, number = target.partition(':')
    text = label or target.split('/')[-1]
    first = ''
    if sep:
        require(0 < int(number) <= len(lines(name)), target)
        first = ' · ' + lines(name)[int(number)-1].strip()[:130]
    else:
        require((ROOT / name).is_file(), target)
    href = '../../' + name + ('#L' + number if sep else '')
    return f'<a href="{escape(href)}" title="{escape(target+first)}">{escape(text)}</a>'


def refs(items):
    return ' · '.join(ref(i) for i in dict.fromkeys(items))


def anchor(key, label=None):
    return f'<a href="#{escape(key)}">{escape(label or key)}</a>'


def links(keys, prefix=''):
    return ' · '.join(anchor(prefix+k, k) for k in keys)


def para(text):
    return '<p>'+text+'</p>'


def section(key, title, intro):
    return f'<section id="{key}"><h2>{escape(title)}</h2>{para(intro)}'


def table(headings, rows):
    header = ''.join('<th scope="col">'+escape(h)+'</th>' for h in headings)
    body = ''.join('<tr'+(f' id="{escape(key)}"' if key else '')+'>'+
                   ''.join('<td>'+cell+'</td>' for cell in cells)+'</tr>\n' for key, cells in rows)
    return f'<div class="scroll"><table><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table></div>'


def bindings(text):
    pattern = r'[.\w/-]+\.(?:rs|py|ts):\d+'
    return re.sub(pattern, lambda m: ref(m[0]), escape(text or ''))


def scan(events):
    # Same symbol formation as rust_variant in build_support/generate.rs.
    # Inline test modules, generic reducers, aliases and disjoint enum names
    # make this a navigation aid only. Never infer coverage from a text match.
    names = {''.join(w[:1].upper()+w[1:] for w in re.split(r'[.\-_:]', event)): event
             for event in events}
    pattern = re.compile(r'\b(?:Event|EventId)::(\w+)')
    hits = defaultdict(list)
    for path in sorted(ROOT.glob('crates/connect-*/src/**/*.rs')):
        if 'tests' in path.parts or path.stem.endswith('tests') or path.name.startswith('test_'):
            continue
        for n, line in enumerate(path.read_text().splitlines(), 1):
            if line.lstrip().startswith('//'):
                continue
            for word in pattern.findall(line):
                if word in names:
                    hits[names[word]].append(f'{path.relative_to(ROOT)}:{n}')
    return hits


def selector(sample):
    name = sample['op']
    if name == 'membership':
        return name+'.'+sample['request']['change']['action']
    if name == 'message_receipt':
        return name+'.'+sample['state']
    return name


def dispatch(source, old):
    api = read('contracts/openapi-application-http.json')
    kinds = {r['selector']: r['response_kind'] for r in api['x-connect-dispatch']}
    cases = read('contracts/application-http-dispatch.json')['cases']
    exact([(selector(r['sample']), r['response_kind']) for r in cases], kinds.items(), 'dispatch')
    named = next(h for h in source['http'] if h['operationId']=='executeNamedApplicationOperation')
    active = {row['name']: row for row in named['operations']}
    exact(active.keys(), [k for k,v in kinds.items() if v is not None], 'named operations')
    tasks = [r['properties']['action']['const'] for r in api['components']['schemas']['Input_TaskCommand']['oneOf']]
    exact([r['task_action'] for r in old['application_cases'] if r['task_action']],
          ['create', *tasks], 'task samples incl. repeated create')
    # The first audit is a fixed record of its commit. Selectors added since are named here.
    later = [('call_release','call'), ('sip_release','sip_leg')]  # PR 21, attested release
    exact([(selector(r['sample']),r['response_kind']) for r in old['application_cases'] if not r['task_action']]+later,
          [(k,v) for k,v in kinds.items() if k!='task'], 'non-task examples')
    rows = []
    for key, response in kinds.items():
        operation = active.get(key)
        target = anchor(operation['flow']) if operation else 'Refused on this route'
        if key == 'task':
            target += para(' · '.join(map(escape,tasks)))
        rows.append(('', [escape(key), escape(response or '—'), target,
                          bindings(operation['implementation']) if operation else 'No canonical fallback']))
    require(len(rows)==71 and len(active)==44 and len(tasks)==16, 'Review application selector changes')
    return table(['POST /v1/operations','Result','Transaction and task actions','Code'],rows)


def generate():
    audit = read(DOC / (NAME+'.json'))
    source = json.loads(re.search(r'<script type="application/json" id="map">(.*?)</script>',
                        (DOC / 'session-runtime-transactions.html').read_text(),re.S)[1])
    runpy.run_path(str(ROOT/'scripts/check-session-runtime-transactions.py'))['verify'](source)
    chart = read('orchestration/connect.yaml')
    rules = chart['transitions']
    old = read(DOC/'connect-orchestration-contract-audit.json')
    ledger = read(DOC/'connect-orchestration-state-machine-plan.json')
    reqs = {r['id']:r for r in ledger['verification']['requirements']}
    contract = read('contracts/sdk-gate-6-api.json')
    methods = {r['id']:r for r in contract['methods']}
    wire = {r['verb']:r for r in source['wire']}
    tx = audit['transactions']
    exact(list(tx), [r[0] for r in source['tx']], 'transaction assessments')
    exact(list(audit['methods']), list(methods), 'SDK methods')
    require(len(tx)==27 and len(methods)==28 and len(rules)==298, 'Review changed baseline')
    require(all(r['implementation_qualified'] is False for r in methods.values()), 'Review SDK qualification')
    require(all(r['status'] in ('conflict','partial') for r in tx.values()), 'Review assessments')
    counts = Counter(r['status'] for r in tx.values())
    families = {f:key for key,_,fs,*_ in source['tx'] for f in fs.split()}
    owners = {r['id']:source['ruleFlows'].get(r['id'], families[r['family'].removeprefix('ORCH-')]) for r in rules}
    chart_refs = defaultdict(set)
    for r in rules:
        for path in r['contract_paths']:
            require((ROOT/path).is_file(),path)
            chart_refs[path].add(owners[r['id']])
    html = []
    add = html.append
    page = (DOC/'connect-voip3-uctp-design.html').read_text()
    verb_text = page.split('id="verbs"',1)[1].split('</table>',1)[0]
    expected = []
    for obj, group in re.findall(r'<tr><td>(\w+): ([^<]+)</td>',verb_text):
        expected.extend((obj,v) for v in group.replace(' (slides)','').split(', '))
    require(len(expected)==21, 'Check action vocabulary in the approved design')
    exact([(r['object'],r['action']) for r in audit['actions']],expected,'action set')
    add(section('actions','01   Actions and public SDK',
        'The <a href="connect-voip3-uctp-design.html#verbs">Connect scope table</a> adds Message send and receive '
        'to the 19 verbs in <a href="https://github.com/eisenzopf/rvoip/blob/9e6b320a14cc9facb37936bb74c4f0a632486bef/docs/voip-3-conversation-model.md#5-the-verbs">the pinned VoIP 3 model, `5</a>. '
        'See the <a href="https://rudeless.ai/voip3">published model</a> and <a href="https://rudeless.ai/talks/von-atlanta/slides#3.1">VON slides</a>. '
        'A verb can describe an observation, a combination of calls or an adapter action. Related commands are shown together. '
        'The wire profile remains connect/2 with UCTP envelope v2. Version 3 identifies the executable chart.'))
    rows = []
    for action in audit['actions']:
        require(set(action['methods'])<=methods.keys() and set(action['wire'])<=wire.keys()
                and set(action['flows'])<=tx.keys(), str(action))
        rows.append(('',[f"<b>{escape(action['object'])}</b><br>{escape(action['action'])}",
                  links(action['methods'],'sdk-') or 'Canonical / raw',
                  links(action['wire'],'wire-')+para(links(action['flows'])),
                  escape(action['scope'])+para(refs(action['refs']))]))
    add(table(['Model action','Frozen method or path','Wire / transaction','What the application can rely on'],rows))
    add(para('Canonical commands can also use the raw channel. '+refs(['crates/connect-client/src/sdk/raw.rs:65',
        'sdk/typescript/src/browser_sdk_raw.ts:91','sdk/typescript/src/node_raw.ts:253','sdk/python/connect_sdk/sdk_raw.py:192'])))
    add('</section>')
    add(section('methods','02   Typed entry points',
        ref('contracts/sdk-gate-6-api.json:69','SDK revision 7')+
        ' specifies 28 methods. All 28 have shared source bindings in Rust, Node, browser and Python. Node and Python delegate through the managed Rust helper. '
        'The frozen contract marks every method as awaiting implementation qualification. Method presence alone cannot establish equivalent behavior.'))
    shared = methods.keys()-{k for action in audit['actions'] for k in action['methods']}
    require(shared=={'operation.status','operation.cancel','operation.reconcile'}, 'Check cross-cutting SDK controls')
    add(para('Three shared operation controls apply across domain actions. '+links(sorted(shared),'sdk-')))
    rows=[]
    for key, row in methods.items():
        targets = audit['methods'][key]
        verb = row['canonical_type']
        rows.append(('sdk-'+key,[f'<b>{escape(key)}</b>'+para(escape(row['target_typescript'])),anchor('wire-'+verb,verb)+
                    para(anchor(wire[verb]['flow'])), '<br>'.join(ref(targets[k],lang+' · '+targets[k].split('/')[-1])
                    for lang,k in [('Rust','rust'),('Node','ts'),('Browser','browser'),('Python','python')]),
                    escape(targets['assessment'])]))
    add(table(['Frozen ID / API','Wire / transaction','Source locations','Assessment'],rows))
    add('</section>')
    add(section('transactions','03   Transaction findings',
        f"{counts['conflict']} conflict and {counts['partial']} partial assessments cover all 27 transaction groups. "
        'Conflict means a concrete mismatch with a governing contract, v3 or the stated storage and wait targets. '
        'Partial means an incomplete cutover or missing proof. Neither label counts failing tests. '
        'The intended owner and cost come from the <a href="session-runtime-transactions.html">migration map</a>. '
        'Coverage links use the existing <a href="connect-orchestration-verification.html#requirements">CO-R requirements and proof cases</a>.'))
    costs={'A':'At most one append per decision','E':'Multiple checkpoints on some paths','P':'Private change','R':'Cold or recovery read','Z':'No new durable writes'}
    for idx,(key,title,groups,req,owner,cost,goal,budget,_) in enumerate(source['tx'],1):
        row=tx[key]
        req_ids = ['CO-R'+n.zfill(3) for n in req.split()]
        cases = [c['id'] for rid in req_ids for c in reqs[rid]['test_cases']]
        add(f'<article id="{key}" class="{row["status"]}"><span class="tag">{row["status"]}</span>'
            f'<h3>{idx:02d} &nbsp; {escape(title)}</h3><p class="small">{escape(owner)} · {costs[cost]} · <a href="connect-contract-master.html#review={key}">Journal-only target</a></p>')
        add(para('<strong>'+escape(row['finding'])+'</strong>'))
        add('<div class="pair">'+para('<b>Rust and service path</b><br>'+escape(row['runtime']))+
            para('<b>SQLite path</b><br>'+escape(row['writes']))+'</div>')
        add(para('<b>Counter-test to run</b> &nbsp; '+escape(row['verify'])))
        add(para(refs(row['refs'])))
        selectors = [rid for rid, owner in source['ruleFlows'].items() if owner == key]
        add(para('YAML v3 · '+(links(selectors,'rule-') or links(groups.split(),'family-') or 'Cross-cutting path without a separate chart family')))
        add('<details><summary>Target, requirements and proof IDs</summary>'+para(escape(goal+' '+budget))+
            para(' · '.join(req_ids))+para(' · '.join(cases))+'</details></article>')
    add('</section>')

    add(section('cost','04   What two writes buy',
        'One ordered append has a single multi-row INSERT into '+ref('crates/connect-durable/migrations/013_session_journal.sql:4','durable_journal_facts')+
        ' and optionally a single batched INSERT into '+ref('crates/connect-durable/migrations/013_session_journal.sql:40','durable_journal_deliveries')+
        '. The latter stores each addressed recipient, epoch and projection. The count excludes transaction controls. '
        'Delivery rows and SQLite work still grow with audience size. No trigger is installed on these two tables.'))
    add(para('Each measured call submits one immediate fact about one fixed Session. Each audience gets a warm-up. '
        'The ordered worker records one elapsed sample and progress callbacks. The isolated WAL fixture records nine samples, '
        'the median and range in microseconds and exact SQLite VM steps. The read, trigger and trigger-body columns belong to that fixture. '
        'These numbers exclude authentication, the server, network, media, cold start and concurrent load.'))
    rows=[]
    exact([i['recipients'] for i in audit['metrics']],[0,1,3,16,256,257,4096],'audiences')
    for i in audit['metrics']:
        require(i['writes']==1+int(i['recipients']>0) and i['controls']==2 and
                not any(i[k] for k in ('reads','triggers','bodies')) and
                i['min_us']<=i['median_us']<=i['max_us'] and i['vm']>0,'journal measurement')
        rows.append(('',[f'{i[k]:,}' for k in ('recipients','writes','controls','reads','triggers','bodies',
               'progress_callbacks','worker_us','vm')]+[f"{i['median_us']:,} ({i['min_us']:,}–{i['max_us']:,})"]))
    add(table(['Recipients','Writes','Controls','Reads','Triggers','Bodies','Worker callbacks','Worker µs',
               'Fixture VM steps','Fixture µs median (range)'],rows))
    add(para(refs(['crates/connect-durable/tests/session_journal.rs:65','crates/connect-durable/tests/session_journal_design.rs:92',
                   'crates/connect-durable/src/session_journal.rs:602','crates/connect-durable/src/session_journal.rs:620',
                   'crates/connect-durable/src/meter.rs:36'])))
    add(para('<b>Complete commands cost more.</b> A native offer can update the operation and external effect, '
        'persist an outcome and append an event batch. Consultation and handoff combine a bounded movement append with other writes. '
        'The remaining Store journal also has a per-row validation trigger. The validation plan separates server observations from the isolated native movement writer. '+
        refs(['crates/connect-durable/src/operations.rs:546','crates/connect-durable/src/external_effects.rs:220',
              'crates/connect-store/src/transitions/native_handoffs.rs:671','crates/connect-store/migrations/148_connection_event_revision.sql:6'])))
    add(para('<b>Authority timing needs a race test.</b> One current-authority callback is evaluated after the provisional INSERTs. '
        'The membership shard lock and additional jobs in the same writer group can intervene before COMMIT. '
        'Route suspension and immediate withdrawal already protect important paths. Block the shard and revoke between the check and commit, then verify no stale publication. '+
        refs(['crates/connect-service/src/session_runtime/membership_journal/receipt.rs:197',
              'crates/connect-session-runtime/src/directory/membership.rs:134','crates/connect-durable/src/worker_receipt.rs:83',
              'crates/connect-durable/src/worker_commit.rs:195','crates/connect-durable/src/worker_commit.rs:356',
              'crates/connect-store/src/authority_writer_boundary/route_changes.rs:182'])))
    add('</section>')
    hits=scan(chart['events'])
    prior=read('orchestration/superseded-v2-rows.json')
    historical={r['id'] for r in prior['rows']}|set(prior['history_only'])
    require(len(historical)==35 and historical<=owners.keys(),'Review superseded selectors')
    add(section('rules','05   Executable YAML v3',
        f"{len(rules)} rows including {len(historical)} superseded selectors, {len(chart['events'])} events and {len(families)} families. "
        'The <a href="../../crates/connect-orchestration/build.rs#L44">compiler</a> reads this chart. '
        'Each row links to its transaction assessment and governing documents. '
        'The last column gives up to three literal Event or EventId symbol locations in Rust src files. '
        'Inline tests and unrelated names may match. Aliases and general selectors may be missed. A match cannot establish execution. '
        'A blank search needs tracing before declaring a rule absent.'))
    anchors={row[1]:n for row,n in zip(source['rules'],source['ruleLines'])}
    def state(values):
        return ', '.join(k+' → '+('/'.join(v) if isinstance(v,list) else v) for k,v in values.items()) or '—'
    for family,key in families.items():
        add(f'<h3 id="family-{family}">{family} · {anchor(key)}</h3>')
        rows=[]
        for r in rules:
            if r['family']!='ORCH-'+family:
                continue
            event = r['on']
            label = ('Historical · ' if r['id'] in historical else '') + r['id'].split('/',1)[1]
            rows.append(('rule-'+r['id'],[ref('orchestration/connect.yaml:'+str(anchors[r['id']]),label)+para(escape(event))+
                     escape(r['proof'])+para(anchor(owners[r['id']])), escape(state(r['from']))+para(escape(', '.join(r['guards']) or '—')),
                     escape(state(r['assign']))+para(escape(', '.join(r['emit']) or '—')),
                     refs(r['contract_paths'])+para(refs(hits[event][:3]) or 'No literal match')]))
        add(table(['Rule / event / proof','Required state and guards','Assignment and emitted effects','Contract / symbol leads'],rows))
    add('</section>')
    add(section('wire','06   Every UCTP envelope',
        'The 70-message inventory comes from the current envelope schema. Blue links connect source bindings to the transaction assessments. '
        'Missing typed methods, dispatch limitations and proof gaps come from the checked source map. An observation need not have a dedicated client request.'))
    rows=[]
    for name,entry in wire.items():
        def sites(*fields):
            return '<br>'.join(ref(i['path']+':'+str(i['line']),i['symbol']) for field in fields for i in entry.get(field,[])) or '—'
        rows.append(('wire-'+name,[f'<b>{escape(name)}</b>'+para((entry['id'] or 'Connect extension')+' · '+escape(entry['direction'])),
                   links(dict.fromkeys([entry['flow'],*[owners[k['id']] for k in entry['chart']]]))+
                   para(links([k['id'] for k in entry['chart']],'rule-'))+para('HTTP command' if entry['http'] else 'Outside HTTP command input'),
                   sites('sdk','managed_sdk','browser_sdk'),sites('server','service'),escape(entry['notes'])+
                   (para(escape(entry['profile']['verification'])) if entry.get('profile',{}).get('verification') else '')+
                   (para('Separate application API · '+sites('related_application')) if entry.get('related_application') else '')+
                   ''.join(para('<strong>'+escape(g)+'</strong>') for g in entry['gaps'])]))
    add(table(['Type / direction','Transaction','Client','Server / service','Scope and gaps'],rows))
    add('</section>')
    add(section('http','07   HTTP and other entry points',
        'All 29 registered method and path pairs are cross-checked against the server inventory. '
        'The 102 route variants include overlapping access to the same transaction. Application fallback refusals are intentional.'))
    rows=[]
    for route in source['http']:
        actions = '<br>'.join(escape(v['name'])+' → '+anchor(v['flow']) for v in route['operations'])
        rows.append(('',[escape(route['method']+' '+route['path'])+para(ref(route['openapi'].split('#')[0],route['operationId'])),
                    bindings(route['handler'])+para(bindings(route['service'])),bindings(route.get('client') or route.get('no_sdk_reason')),actions]))
    require(sum(len(x['operations']) for x in source['http'])==102,'Review route variant changes')
    add(table(['Route / OpenAPI','Handler / service','Client','Variants'], rows))
    for other in source['extra']:
        add(para('<b>'+escape(other['transport'])+'</b> · '+bindings(other['registration'])+' · '+
                 bindings(other['handler'])+' · '+escape(other['note'])))
    for block in source['unsupported']:
        add(para('<b>'+escape(block['path'])+'</b> · '+escape(block['reason'])+' '+escape(', '.join(block['selectors']))))
    add('<h3>Named application dispatch</h3>')
    add(para('The current OpenAPI and dispatch samples contain 71 selectors, including 44 supported and 27 refused. '
             'Expanding task to 16 actions yields 86 distinct cases. The historical audit counted task.create twice in its 85 samples and precedes the two release selectors. '
             'These counts describe dispatch, without proving business admission.'))
    add(dispatch(source,old))
    add('</section>')
    artifacts={r['path']:r for r in old['artifacts']}
    files=subprocess.check_output(['git','ls-files','contracts'],cwd=ROOT,text=True).splitlines()
    witness='contracts/sdk-api/rust/participant_surface.rs'
    artifacts[witness]={'sha256':None, 'target_owner':'Added for ALIGN-045, shared and native Rust SDK consumers'}
    artifacts['contracts/fixtures/problem-status-kinds.json'] = {
        'sha256': None, 'target_owner': 'Shared public problem kinds for Rust, Node, browser and Python'}
    for name in ('call_release','sip_release'):  # PR 21, with the refused form of each
        for folder in ('','negative/'):
            artifacts[f'contracts/fixtures/{folder}{name}.json'] = {
                'sha256': None, 'target_owner': 'Proof.fixture, added with the attested telephone release'}
    exact(files, list(artifacts), 'review added or removed contracts')
    changed = {name for name in files if artifacts[name]['sha256']!=digest(name)}
    add(section('inventory','08   Contract currency',
        f"{len(files)} tracked artifacts checked by SHA-256 against the preserved "
        f'<a href="connect-orchestration-contract-audit.html">historical audit</a> at {old["audited_product_commit"][:9]}. '
        f'{len(changed)} differ, including this review’s mechanical HTTP inventory correction. '
        'An unchanged file can have obsolete bindings. An indirect reference can still govern a transaction. '
        'This index checks inventory and chart links. It does not certify every clause or test vector.'))
    add(para('The old audit records 67 envelope names. The three added handoff observations are in the new source map. '
            'The event writer registry still names removed lifecycle modules. The authority registry describes the schema 34 checkpoint. '
            'Keep the required ordering and revocation semantics while rebinding those registries to schema 156 and the Rust owners. '+
            refs(['contracts/gate6-event-writers.json:17','contracts/gate6-event-writers.json:70',
                  'contracts/gate6-event-writers.json:79','contracts/gate6-authority-writers.json:4',
                  'crates/connect-store/migrations/155_runtime_session_owner.sql:1'])))
    rows=[]
    for name in sorted(files,key=lambda p:(p not in changed,p)):
        prior=artifacts[name]
        rows.append(('',[ref(name,name.removeprefix('contracts/')), 'New' if prior['sha256'] is None else 'Changed' if name in changed else 'Same digest',
                    escape(prior['target_owner']),links(sorted(chart_refs[name])) or 'No direct row citation',
                    '<code title="'+digest(name)+'">'+digest(name)[:12]+'</code>']))
    add(table(['Artifact','vs. baseline','Prior scope','Direct v3 links','SHA-256'],rows))
    add('</section>')
    add(section('requirements','09   Requirement and clause trace',
        'The ledger provides 63 CO-R requirements. The transaction map explicitly names 51. '
        'The other twelve concern design, ownership, coverage or qualification across the system. '
        'Task and proof links retain their existing status. Each assessment above proposes a check without closing a ledger case.'))
    mapped = defaultdict(list)
    for key,_,_,ids,*_ in source['tx']:
        for i in ids.split():
            mapped['CO-R'+i.zfill(3)].append(key)
    require(len(mapped)==51 and len(reqs)==63,'Review cross-cutting requirements')
    add(table(['Requirement','Transactions','Tasks / proofs','Existing status'],
              [('',[k+para(escape(q['title'])),links(mapped[k]) or 'Cross-cutting',
                    escape(', '.join(q['tasks']))+para(escape(', '.join(q['proof_ids']))),escape(q['status'])])
               for k,q in reqs.items()]))
    clauses = {r['id']:r for r in read('contracts/uctp-gate-6-requirements.json')['requirements']}
    exact(list(clauses), [r['id'] for r in old['uctp_clauses']], 'UCTP clauses')
    add('<h3>UCTP baseline clauses</h3>')
    add(para('Current requirement records match the 207 source records in the original audit. '
             '104 historical family mappings still resolve to v3 family names. 103 have a boundary classification. '
             'These retain source lineage and do not certify the old mapping against changes in semantics. '
             +ref('contracts/uctp-gate-6-requirements.json')))
    rows=[]
    for r in old['uctp_clauses']:
        q=clauses[r['id']]
        require(all(r[k]==v for k,v in q.items()), 'Changed baseline clause '+r['id'])
        groups=[f.removeprefix('ORCH-') for f in r['transition_refs']]
        rows.append(('',[r['id']+para(escape(q['heading'])),escape(q['classification'])+
                   para(escape(', '.join(q['implementation_items']))),links(groups,'family-') or
                   escape(', '.join(r['boundary_refs'])),links(dict.fromkeys(families[g] for g in groups)) or
                   escape(q['owner_component'])]))
    require(len(clauses)==207 and sum(r['boundary_only'] for r in old['uctp_clauses'])==103,'Review clause totals')
    add(table(['Clause / section','Class / gate items','Family or boundary','Transactions or owner'], rows))
    add('</section>')
    add(section('checks','10   Evidence and limits',
        escape(audit['profile'])+'. Results refer to the audited product revision. A documentation check only verifies structure. '
        'No remote/provider run, full Gate 6 matrix, Linux qualification, server load trial or end-to-end SDK qualification was attempted.'))
    suites={'journal':('connect-durable',['session_journal','session_journal_design']),
            'owners':('connect-session-runtime',['membership_owner','resident_recovery','connection_controls']),
            'yaml':('connect-orchestration',['v3_runtime_rules','compiler_validation','native_handoff_model_versions'])}
    for name,(crate,targets) in suites.items():
        tests=audit['tests'][name]
        files=[f'crates/{crate}/tests/{t}.rs' for t in targets]
        src='\n'.join((ROOT/p).read_text() for p in files)
        for test in tests:
            require('fn '+test+'(' in src,test)
        command='cargo test --locked --offline -p '+crate+''.join(' --test '+t for t in targets)+' -- --test-threads=1 --nocapture'
        add(f'<details><summary>{len(tests)} passed · {crate}</summary>'+para(refs(files))+para('<code>'+command+'</code>')+
            '<ol>'+''.join('<li>'+escape(t)+'</li>' for t in tests)+'</ol></details>')
    add(para('Run scripts/prepare-dependencies.sh before building. The writer and runtime test binaries used D2 scratch. '
             'The Gate 6 contract check covered 207 source clauses, 49 baseline and 70 target envelopes and 329 schema vectors. '
             'Schema bootstrap, transaction map, current HTTP inventory, historical orchestration inventory and verification checks passed. '
             'Current Gate 6 schema, canonical, protected, enrollment, record mutation and application-family generation checks passed.'))
    add(para('<b>December 14 corrections.</b> The SDK source verifier and the conversation, membership and event generators now follow current sources. '
             'The earlier test counts refer to the original audit scope. See the <a href="connect-journal-validation-plan.md">current plan</a> for scoped corrections.'))
    add(para(refs(['scripts/check-gate6-sdk-contract.py:35','scripts/generate-gate6-event-reference.py:97',
                   'scripts/generate-gate6-conversation-reference.py:1','scripts/generate-gate6-membership-reference.py:1'])))
    add(para('Independent source reviews checked public bindings, host teardown, event order, codec scope, media completion order, '
             'ICE custody and signal retention. Counter-tests listed above are proposed work. No gate or matrix result changes here.'))
    add('</section>')
    template=(ROOT/'scripts/runtime-contract-audit-template.html').read_text()
    metrics = {
        'ACTIONS': len(audit['actions']), 'METHODS': len(methods), 'TRANSACTIONS': len(tx),
        'RULES': len(rules)-len(historical), 'EARLIER': sum(len(audit['tests'][k]) for k in suites),
        'OPEN': sum(not g.get('source_corrected') for g in read(DOC/'connect-contract-gaps.json')),
    }
    for key, value in metrics.items():
        require(template.count('@@'+key+'@@')==1, 'Review summary count '+key)
        template=template.replace('@@'+key+'@@',str(value))
    rendered = (template.replace('@@PRODUCT@@',audit['product']).replace('@@CONFLICT@@',str(counts['conflict']))
            .replace('@@PARTIAL@@',str(counts['partial'])).replace('@@REPORT@@','\n'.join(html)))
    ids=re.findall(r' id="([^"]+)"', rendered)
    require(len(set(ids))==len(ids), 'Duplicate HTML anchor')
    for link in re.findall(r'href="([^"]+)"', rendered):
        if link.startswith('#'):
            require(link[1:] in ids, 'Missing anchor '+link)
        elif not link.startswith('https://'):
            require((DOC / link.split('#')[0]).exists(), 'Missing target '+link)
    return rendered


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write',action='store_true',help='Regenerate the offline review after source review')
    args = parser.parse_args()
    target = DOC / (NAME+'.html')
    output = generate()
    if args.write:
        target.write_text(output)
    require(target.read_text()==output,'Audit is stale. Review findings and run with --write.')
    print('21 actions, 28 SDK methods, 27 transactions, 298 chart rows, 70 envelopes, 29 HTTP pairs and 170 artifacts. Source integrity only.')
