#!/usr/bin/env python3
"""Generate linked developer validation pages. Stable numbers are allocated only by --allocate."""
import argparse
from runtime_validation_receipts import LOWER_LEVEL_REVIEWS, references, regression_key, retired, validate_receipts
import csv
import hashlib
import html
import io
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT/'docs/developer'
OUT = DOC/'validation'
MASTER = DOC/'connect-top-down-validation'
REGISTER = DOC/'connect-validation-ids.json'
LEDGER = 'docs/developer/connect-orchestration-state-machine-plan.json'
MODEL = 'docs/developer/connect-voip3-uctp-design.html'
CHART = 'orchestration/connect.yaml'
PLAN = 'docs/developer/connect-journal-checkpoints.json'
PAGES = {
    'home': ('Master validation', 'Follow the design to a function or start with a call site and trace its authority.'),
    'model': ('VoIP 3 model', 'Six nouns, their actions, design decisions and governing requirements.'),
    'contracts': ('Contract library', 'Files, clauses, sections, fields, declarations and examples. A vector exercises a requirement.'),
    'wire': ('UCTP and HTTP', 'Commands, events, API schemas and registered server routes.'),
    'rules': ('YAML v3', 'Executable selectors and their inputs. Historical selectors are identified separately.'),
    'sdk': ('SDK functions', 'Shared API targets, language declarations, specialized handles and implementation coverage.'),
    'storage': ('Transactions and journal', 'Live Rust owners, append boundaries, recovery and current SQL dependencies.'),
    'code': ('Implementation', 'Rust, Python and TypeScript functions, call sites, adapters and ordered SDK routes.'),
    'proof': ('Verification', 'Acceptance items, ledger cases, change reviews, historical failures and open findings.'),
}


def read(path):
    return json.loads((ROOT/path).read_text())


def require(ok, message):
    if not ok:
        raise ValueError(message)


def strings(text):
    return text.split(' | ') if text else []


def brief(data):
    return data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, separators=(', ', ' = '))

# Recorded runs of tests whose function the server does not call.
UNUSED_IN_SERVER = {
    'RTEST-265': 'crates/connect-session-runtime/src/handoff/transfer.rs#Handoffs::handoff',
    # Still a regression reference of its change review, but ad8a93b1d took it
    # out of the findings: it drives Handoffs::handoff, which the server does not call.
    'RTEST-758': 'crates/connect-session-runtime/src/handoff/transfer.rs#Handoffs::handoff',
}

# Current place of a cited contract line, and the line its number was issued for.
CITED_AS = {
    'contracts/openapi-canonical-http.json:603': 604,
    'contracts/connect-audiences.md:33': 23,
    'contracts/connect-audiences.md:44': 34,
    'contracts/connect-audiences.md:52': 42,
    'contracts/connect-audiences.md:66': 56,
    'contracts/connect-control-v1.md:221': 204,
    'contracts/connect-events.md:14': 11,
    'contracts/connect-events.md:16': 13,
    'contracts/connect-events.md:28': 20,
    'contracts/connect-events.md:63': 28,
    'contracts/connect-events.md:99': 39,
    'contracts/connect-events.md:164': 98,
    'contracts/connect-events.md:169': 103,
    'contracts/connect-operations.md:196': 133,
    'contracts/connect-transitions.md:70': 49,
    'contracts/connect-transitions.md:77': 56,
    'contracts/connect-transitions.md:156': 128,
    'contracts/connect-transitions.md:158': 130,
    'contracts/connect-transitions.md:159': 131,
    'contracts/connect-transitions.md:390': 338,
    'contracts/connect-uctp.md:223': 185,
    'contracts/connect-uctp.md:240': 202,
    'contracts/connect-uctp.md:242': 204,
    'contracts/connect-uctp.md:243': 205,
    'contracts/connect-uctp.md:248': 210,
    'contracts/connect-uctp.md:253': 215,
    'contracts/native-lifecycle-profile.md:37': 32,
    'contracts/native-lifecycle-profile.md:52': 47,
    'contracts/native-lifecycle-profile.md:60': 53,
    'contracts/native-lifecycle-profile.md:74': 67,
    'contracts/native-lifecycle-profile.md:80': 73,
    'contracts/connect-uctp.md:461': 423,
}


class Numbers:
    def __init__(self, allocate):
        self.allocate = allocate
        self.data = read(REGISTER) if REGISTER.exists() else {}
        self.used = defaultdict(set)

    def issue(self, prefix, key):
        entries = self.data.setdefault(prefix, [])
        if key not in entries:
            require(self.allocate, f'Unnumbered {prefix} item {key}. Review before --allocate --write.')
            entries.append(key)
        self.used[prefix].add(key)
        return prefix + '-' + str(entries.index(key)+1).zfill(3) if prefix != 'C' else 'C'+str(entries.index(key)+1).zfill(3)

    def verify(self):
        for prefix, values in self.data.items():
            require(len(values) == len(set(values)), 'Duplicate registry key '+prefix)
            missing = set(values)-self.used[prefix]
            require(not missing, f'Review retired or renamed identifiers in {prefix}: {sorted(missing)[:3]}')
        if (ROOT/'.git').exists() and subprocess.run(
                ['git','cat-file','-e','HEAD:docs/developer/connect-validation-ids.json'],
                cwd=ROOT, stderr=subprocess.DEVNULL).returncode == 0:
            prev = json.loads(subprocess.check_output(
                ['git','show','HEAD:docs/developer/connect-validation-ids.json'], cwd=ROOT))
            for group, values in prev.items():
                require(self.data.get(group, [])[:len(values)] == values, 'Never reassign published numbers '+group)


class Index:
    def __init__(self, numbers):
        self.numbers = numbers
        self.items = {}
        self.links = defaultdict(lambda: defaultdict(list))
        self.names = {}

    def add(self, page, code, key, title, kind, source, note='', status='', original=''):
        if not code:
            code = key
        else:
            code = self.numbers.issue(code, key)
        require(code not in self.items and key not in self.names, 'Duplicate item '+key)
        require(re.fullmatch(r'[A-Za-z0-9_-]+', code), code)
        require((ROOT/source.split('#')[0].split(':')[0]).is_file(), source)
        self.items[code] = dict(page=page, title=title, kind=kind, source=source, note=note,
                                status=status, original=original)
        self.names[key] = code
        return code

    def edge(self, a, b, relation, reverse):
        for x, y, label in ((a,b,relation), (b,a,reverse)):
            require(x in self.items and y in self.items, f'Broken edge {x} to {y}')
            if x != y and y not in self.links[x][label]:
                self.links[x][label].append(y)

    def verify(self):
        # Cross-cutting counterexamples can guard a finding even when the
        # owning change review has a narrower scope. Audit both directions.
        expected = read(DOC/'connect-runtime-active-batch.json')
        reverse = defaultdict(set)
        for code, item in expected.items():
            checks = set(item['checks'])
            require(len(checks) == len(item['checks']) and checks and
                    set(self.links[code].get('Assigned regressions', ())) == checks,
                    'Incomplete assigned regressions ' + code)
            for key in checks:
                require(key.startswith('RTEST-') and key in self.items, 'Unknown assigned check ' + key)
                require(self.items[key]['status'] != 'Retired', 'A retired test is assigned to ' + code)
                reverse[key].add(code)
            # Tests this finding once had. Only a retired number, or a test of
            # code the server does not call, may leave a finding this way.
            former = item.get('former', [])
            require(len(set(former)) == len(former) and not checks & set(former) and all(
                self.items.get(key, {}).get('status') == 'Retired' or key in UNUSED_IN_SERVER
                for key in former), 'A former check must be retired or unused in the server: ' + code)
        for code, edges in self.links.items():
            require(set(edges.get('Required by findings', ())) == reverse.get(code, set()),
                    'Incorrect regression owners ' + code)
            require(code in expected or 'Assigned regressions' not in edges,
                    'Unexpected finding owner ' + code)
        for src, edges in self.links.items():
            for group in edges.values():
                for dst in group:
                    require(any(src in e for e in self.links[dst].values()), 'Missing reverse '+src+' '+dst)
        for code, item in self.items.items():
            if item['kind']=='Change review':
                profile = self.links[code].get('Reviewed profile')
                if code in LOWER_LEVEL_REVIEWS:
                    require((self.links[code].get('Reviewed transactions'), profile) == LOWER_LEVEL_REVIEWS[code]
                            and not self.links[code].get('Reviewed methods'), 'Review lower-level entry points ' + code)
                else:
                    require(self.links[code].get('Reviewed methods') and not profile, 'Missing SDK coverage ' + code)
                require(all(self.links[code].get('Reviewed ' + field)
                            for field in ('transactions', 'requirements', 'obligations', 'findings', 'functions'))
                        and self.links[code].get('Regression references'), 'Incomplete change review ' + code)
            if item['kind']=='SDK method':
                require({'UCTP command','Primary transaction','SDK implementation' if item['status']!='Open'
                         else 'Lower-level command'} <= self.links[code].keys(), 'SDK route '+code)
            if code in ('YAML-107', 'YAML-109'):
                require(self.links[code].get('Signal profile') == ['C123'] and
                        code in self.links['C123'].get('Profile rules', []), 'Missing signal profile ' + code)
            if item['kind']=='YAML v3':
                require('Trigger' in self.links[code] and 'Transaction scope' in self.links[code], code)
            if item['kind']=='Historical rule':
                require('VoIP 3 action' not in self.links[code], 'Historical dispatch '+code)
            if item['kind']=='Requirement':
                require(len(self.links[code]['Test cases']) >= 2, 'Missing test cases '+code)
            if item['kind']=='Transaction':
                require('Journal paths' in self.links[code], code)
            item['links'] = self.links[code]


def bound_status(binding):
    """A binding names a test; it does not say the test ran. The ledger's `last_run` says so when no
    confirming run executed it, and the row then reads so in its status, not only in its note."""
    if not binding:
        return 'Unbound'
    return 'Bound, not run since the migration' if binding.get('last_run', '').startswith('Not run') else 'Bound'


def binding_source(binding, selector):
    path, symbol = binding['path'], binding[selector]
    text = (ROOT/path).read_text()
    require(symbol and text.count(symbol) == 1, 'Missing or ambiguous binding '+path+' '+symbol)
    return path+':'+str(text.count('\n', 0, text.index(symbol))+1)


def production_key(requirement, binding):
    return 'Production/'+requirement+'/'+binding.get('stable_path',binding['path'])+'#'+binding.get('stable_symbol',binding['symbol'])


def validate_ledger_and_yaml(index):
    """Check these relationships against their authorities even if both edges were erased."""
    ledger, chart = read(LEDGER), read(CHART)
    names, items, links = index.names, index.items, index.links
    docs = {v['source']: k for k,v in items.items()
            if v['kind'] in ('Contract file','Architecture decision')}
    def exact(code, relation, expected, reverse):
        expected = list(dict.fromkeys(expected))
        require(links[code].get(relation, []) == expected, 'Wrong '+relation+' for '+code)
        for target in expected:
            require(code in links[target].get(reverse, []), 'Missing '+reverse+' for '+target)

    # A reconciliation handle can be restored, observed or cancelled. Its
    # policy reference comes only from the completed codec update.
    codec = read('contracts/sdk-gate-6-api.json')['session_codec_reconciliation']
    for field in codec['continuation']['required']:
        src = names['Field/SDK/session_codec_reconciliation/'+field]
        exact(src,'Policy selectors',[names['ORCH-SESSION-UPDATE/renegotiate'],
                                     names['ORCH-SESSION-UPDATE/applied']],'Codec fields')
        exact(src,'Command scope',[names['UCTP/'+k] for k in
                                   ('session.update','operation.get','operation.cancel')],'Bound fields')
    # The two public APIs share the operation descriptor, yet have
    # different audiences, revision requirements and start selectors.
    variants = read(DOC/'connect-sdk-routes.json')['session.invite']['variants']
    exact('SDK-007', 'SDK variant', ['VAR-004','VAR-005'], 'SDK scope')
    chart_rules = {row['id']: row for row in chart['transitions']}
    for name, code, shape, functions, selectors in [
        ('open','VAR-004',('zero-or-more','absent','initial-offer'),
         ['RS-053','PY-007','TS-013','TS-014'], ['YAML-235','YAML-237']),
        ('extend','VAR-005',('one-or-more','required','current'),
         ['RS-055','PY-028','TS-055','TS-056'], ['YAML-236']),
    ]:
        variant = variants[name]
        require(code == names['Invite/'+name]
                and tuple(variant[k] for k in ('targets','revision','media')) == shape,
                'Wrong invitation shape '+code)
        exact(code,'Variant implementations',functions,'Invitation variant')
        exact(code,'Admission selectors',selectors,'Invitation variant')
        exact(code,'UCTP command',['WIRE-013'],'Invitation variant')
        exact(code,'Transaction scope',['TX-001'],'SDK variant')
        opening = name == 'open'
        pointer = '/methods/6' if opening else '/existing_session_invitation'
        require(items[code]['source'] == 'contracts/sdk-gate-6-api.json#'+pointer,
                'Wrong API declaration for '+code)
        exact(code,'Model action',['VOIP-007' if opening else 'VOIP-010'],'Invitation variant')
        exact(code,'SDK entry step',['STEP-139' if opening else 'STEP-140'],'Invitation variant')
        exact(code,'Managed wrapper',['BRG-007'],'Invitation variant')
        declarations = (['C152-151','C149-144','C156-127'] if opening else
                        ['C152-103','C149-105','C156-092'])
        clauses = [] if opening else [f'C160-{n}' for n in range(117,124)]
        exact(code,'SDK contract',declarations+['C160-089','C126-204']+clauses,'Invitation variant')
        for rule_id in selectors:
            rule = chart_rules[items[rule_id]['original']]
            states = ['absent'] if name == 'open' else ['negotiating','active']
            guard = 'soloIssuerOnly' if rule_id == 'YAML-237' else 'hasInvitees'
            require(rule['from']['Session.engagement'] == states and guard in rule['guards']
                    and 'currentRevision' in rule['guards'], 'Wrong invitation selector '+rule_id)
    exact('CHANGE-21','Activation and grace',['YAML-043','YAML-098','YAML-099','YAML-093'],
          'Movement prerequisite')

    def evidence(code, row):
        exact(code,'Evidence records',[names['Evidence/'+p] for p in row['evidence']],'Recorded for')

    for task in ledger['tasks']+ledger['subtasks']:
        code = task['id']
        exact(code,'Depends on',task['depends_on'],'Dependent tasks')
        exact(code,'Required proofs',task['required_proofs'],'Implementation tasks')
        exact(code,'Parent task',[task['parent']] if task.get('parent') else [],'Subtasks')
        evidence(code, task)
    for proof in ledger['vision_proofs']:
        exact(proof['id'],'Implementation tasks',proof['tasks'],'Design proofs')
        evidence(proof['id'], proof)
    for proof in ledger['proof_specs']:
        evidence(proof['id'], proof)
    for r in ledger['verification']['requirements']:
        code, decision = r['id'], r['decision_dependency']
        exact(code,'Decision dependency',[decision] if decision else [],'Dependent requirements')
        exact(code,'Tasks and proofs',r['tasks']+r['proof_ids'],'Requirements')
        exact(code,'Governing documents',[docs[p.split('#')[0]] for p in r['contract_refs']],'Requirements')
        exact(code,'Production bindings',[names[production_key(code,b)] for b in r['production_bindings']],
              'Requirement')
        for binding in r['production_bindings']:
            ref = names[production_key(code,binding)]
            require(items[ref]['source']==binding_source(binding,'symbol'), 'Wrong binding '+ref)
        cases = r['test_cases']
        require({case['kind'] for case in cases}=={'positive','counterexample'}, 'Case kinds '+code)
        exact(code,'Test cases',[case['id'] for case in cases],'Requirement')
        for case in cases:
            item = items[case['id']]
            binding = case['binding']
            require(item['kind']==case['kind'].capitalize()
                    and item['status']==bound_status(binding)
                    and item['source']==(binding_source(binding,'selector') if binding else LEDGER),
                    'Wrong test binding '+case['id'])
        evidence(code, r)
    exact('CO-R001','YAML declarations',[names['wire_bindings/'+k] for k in chart['wire_bindings']],
          'Authoring requirement')
    for name, value in chart['facts'].items():
        exact(names['facts/'+name],'Type',[names['types/'+value]],'Facts')
    for name, event in chart['events'].items():
        code, wire = names['events/'+name], names.get('UCTP/'+event['source'])
        exact(code,'Normalized from',[wire] if wire else [],'Normalized events')
        exact(code,'Field types',[names['types/'+v] for v in event['fields'].values()],'Events')
    for name, expr in chart['guards'].items():
        facts = [names['facts/'+v[5:]] for v in (expr['left'],expr['right'])
                 if isinstance(v,str) and v.startswith('fact.')]
        exact(names['guards/'+name],'Facts',facts,'Guards')
    for rule in chart['transitions']:
        code = names[rule['id']]
        exact(code,'Proof',[rule['proof']],'Selectors')
        exact(code,'Trigger',[names['events/'+rule['on']]],'Selectors')
        exact(code,'Governing documents',[docs[p] for p in rule['contract_paths']],'YAML rules')
        regions = sorted(set(rule['from']) | set(rule['assign']))
        for group, keys in [('regions',regions), ('guards',rule['guards']), ('effects',rule['emit'])]:
            exact(code,group.capitalize(),[names[group+'/'+key] for key in keys],'Selectors')
        fields = chart['events'][rule['on']]['fields']
        for name in rule['guards']:
            guard = chart['guards'][name]
            for v in (guard['left'], guard['right']):
                if isinstance(v,str) and v.startswith('event.'):
                    require(v[6:] in fields, 'Missing event field '+v+' for '+code)


def check_rust_step(key, title, ref, site):
    require(site and title.split('::')[-1] == site[2].split('::')[-1],
            f'Wrong Rust function for {key} at {ref}. Expected {title}, found {site}')


def self_test_ledger_and_yaml(index):
    validate_ledger_and_yaml(index)
    for wrong in (None, (10, 14, 'Runtime::stage_consultation_accept')):
        try:
            check_rust_step('countercase', 'Runtime::reserve_membership_commit', 'file.rs:11', wrong)
        except ValueError:
            continue
        raise ValueError('Accepted a shifted SDK source anchor')
    checks = [
        ('Contract field','Policy selectors','Codec fields'),
        ('SDK variant','Variant implementations','Invitation variant'),
        ('SDK variant','Admission selectors','Invitation variant'),
        ('SDK variant','Model action','Invitation variant'),
        ('SDK variant','SDK entry step','Invitation variant'),
        ('SDK variant','SDK contract','Invitation variant'),
        ('SDK variant','Managed wrapper','Invitation variant'),
        ('Change review','Activation and grace','Movement prerequisite'),
        ('YAML v3','Proof','Selectors'), ('YAML v3','Guards','Selectors'),
        ('YAML v3','Effects','Selectors'), ('YAML events','Normalized from','Normalized events'),
        ('YAML facts','Type','Facts'), ('Requirement','Production bindings','Requirement'),
        ('Requirement','Decision dependency','Dependent requirements'),
        ('Requirement','Test cases','Requirement'), ('Implementation task','Depends on','Dependent tasks'),
    ]
    for kind, relation, reverse in checks:
        src = next(k for k,v in index.items.items() if v['kind']==kind and index.links[k].get(relation))
        forward = index.links[src][relation]
        target = forward.pop(0)
        backward = index.links[target][reverse]
        position = backward.index(src)
        backward.pop(position)
        try:
            validate_ledger_and_yaml(index)
        except ValueError as exc:
            require(str(exc)=='Wrong '+relation+' for '+src, 'Unexpected failure '+str(exc))
        else:
            raise ValueError('Accepted missing '+relation+' for '+src)
        finally:
            forward.insert(0,target)
            backward.insert(position,src)
    validate_ledger_and_yaml(index)
    print(f'Rejected {len(checks)} missing ledger and YAML relationships in both directions.')


def build(numbers):
    graph = Index(numbers)
    add, edge, names = graph.add, graph.edge, graph.names
    with (DOC/'connect-contract-master.csv').open(newline='') as f:
        rows = {r['id']:r for r in csv.DictReader(f)}
    actions = read(DOC/'connect-action-expectations.json')['actions']
    ledger = read(LEDGER)
    proof = ledger['verification']
    journal = read(PLAN)['flows']
    y = read(CHART)
    model = (ROOT/MODEL).read_text()
    transaction_map = (DOC/'session-runtime-transactions.html').read_text()
    mapping = json.loads(re.search('id="map">(.*?)</script>',transaction_map,re.S)[1])
    files = sorted(r['source'] for r in rows.values() if r['kind']=='Artifact')
    docs = {p:numbers.issue('C',p) for p in files}
    kinds = {
        'Action':('model','VOIP'), 'Transaction':('storage','TX'), 'SDK method':('sdk','SDK'),
        'Wire':('wire','WIRE'), 'YAML v3':('rules','YAML'), 'Historical rule':('rules','YAML'),
        'Gap':('proof',None), 'Requirement':('model',None), 'UCTP clause':('contracts',None),
        'SQL table':('storage','SQL'), 'Rust SDK':('sdk','RUST'), 'SDK variant':('sdk','VAR'),
        'SDK transport':('code','ADP'), 'Managed wrapper':('code','BRG'), 'SDK HTTP function':('sdk','FUNC'),
    }
    for key, r in rows.items():
        kind, source = r['kind'], r['source']
        doc = source.split('#')[0].split(':')[0]
        note = r['note']
        if r['review']:
            note += '\nVerification · '+r['review']
        if kind == 'Artifact':
            code = add('contracts', None, docs[doc], doc[10:], 'Contract file', source, note, r['status'], key)
            names[key] = code
            continue
        if kind in kinds:
            page, prefix = kinds[kind]
        elif kind.startswith('Call'):
            page, prefix = 'code','STEP'
        else:
            page = 'sdk' if kind.startswith('SDK') else (
                'wire' if kind.startswith(('OpenAPI','HTTP')) else 'contracts')
            prefix = docs[doc]
        if kind=='Action':
            act = actions[r['title']]
            note = act['must']+'\nBoundary · '+act['boundary']+'\nCounterexample · '+act['reject']
        status = r['status']
        if kind=='Gap':
            status = 'P'+r['priority']+' · '+('Source corrected' if status=='Source' else status)
        if kind=='Wire':
            w = next(w for w in mapping['wire'] if w['verb']==r['title'])
            if w['id']:
                note = w['id']+' · '+note
        add(page, prefix, key, r['title'], kind, source, note, status, key)
    # Each SDK function of an HTTP endpoint, beside that endpoint and the Rust handle that calls it.
    for q in read(DOC/'sdk-http-parity.json')['rows']:
        function = names.get('SDKHTTP/'+q['id']) if 'id' in q else None
        if function:
            edge(function,names['HTTP/'+q['key']],'HTTP endpoint','SDK function')
            if 'Rust/'+q['rust'].replace('::','.') in names:
                edge(function,names['Rust/'+q['rust'].replace('::','.')],'Rust handle','SDK function of an endpoint')
    for n, section in enumerate(proof['section_coverage']):
        name = section['section']
        section_id = add('model','DES','Section/'+name,name.replace('-',' ').capitalize(),
                         'Design section',MODEL+'#'+name,section['classification'])
        for rid in section['requirements']:
            edge(section_id, rid, 'Requirements','Design')
        content = model.split('id="'+name+'"',1)[1].split('</section>',1)[0]
        for path in re.findall(r'href="\.\./\.\./(contracts/[^"#]+)', content):
            if path in docs:
                edge(section_id,docs[path],'Cited contracts','Design sections')
    nouns = re.findall(r'<article><h3>(\w+) — ([^<]+)</h3><p>(.*?)</p>',model.split('id="nouns"')[1].split('</section>')[0],re.S)
    require(len(nouns)==6,'Check the six VoIP 3 nouns')
    for noun, label, description in nouns:
        code = add('model','NOUN','Noun/'+noun,noun,'VoIP 3 noun',MODEL+'#nouns',
                   label.capitalize()+'. '+html.unescape(re.sub('<[^>]+>', '', description)))
        edge(code,names['Section/nouns'],'Design','Nouns')
    citations = {}
    for k, v in actions.items():
        src = names['Action/'+k]
        edge(src, names['Noun/'+k.split('.')[0]], 'Noun','VoIP 3 actions')
        edge(src, names['Section/verbs'], 'Design','Actions')
        for method in v['methods']:
            why = v.get('related_methods',{}).get(method)
            edge(src,names['SDK/'+method], 'Supporting SDK method' if why else 'SDK method',
                 'Supports action' if why else 'VoIP 3 action')
            if why:
                graph.items[src]['note']+='\n'+method+' · '+why
        for wire in v['wire']:
            edge(src,names['UCTP/'+wire], 'UCTP','VoIP 3 action')
        for rule in v['rules']:
            edge(src,names[rule], 'Reviewed rules','VoIP 3 action')
        for ref in v['contract']:
            path,line = ref.split(':')
            edge(src,docs[path],'Governing documents','VoIP 3 action')
            if ref not in citations:
                title = (ROOT/path).read_text().splitlines()[int(line)-1].strip()
                # A number identifies the same language after text above it
                # changes. Display the current source line.
                original = f'{path}:{CITED_AS.get(ref, line)}'
                citations[ref] = add('contracts', docs[path], 'Citation/'+original, title or path, 'Governing text', ref)
                edge(citations[ref],docs[path],'Document','Citations')
                for key, record in rows.items():
                    if record['source']==ref:
                        edge(citations[ref],names[key],'Contract item','Cited text')
            edge(src,citations[ref],'Governing text','VoIP 3 action')
    for wire in mapping['wire']:
        code = names['UCTP/'+wire['verb']]
        for selector in wire['chart']:
            rule = names[selector['id']]
            if graph.items[rule]['kind']=='YAML v3':
                edge(code,rule,'Current selectors','UCTP scope')
    tone = names['UCTP/dtmf.received']
    require(tone == 'WIRE-040' and rows['UCTP/dtmf.received']['flows'] == 'signal',
            'Observed tones must follow the signal receipt and delivery rules')
    for clause in ('U6-REQ-0114','U6-REQ-0115'):
        edge(tone, names[clause], 'Tone provenance', 'Observed signal')
    ice = names['ORCH-REPAIR/candidate']
    require(ice == 'YAML-089' and names['UCTP/connection.ice-candidate'] in graph.links[ice]['UCTP scope'],
            'Check candidate profile alignment')
    for src in (ice, names['UCTP/connection.ice-candidate']):
        edge(src, names['U6-REQ-0168'], 'Optional ICE profile', 'ICE scope')
    for decision in re.findall(r'id="(VC-D\d+)"',model):
        heading = model.split('id="'+decision+'"',1)[1].split('<h3>',1)[1].split('</h3>',1)[0]
        add('model',None,decision,html.unescape(re.sub('<[^>]+>','',heading)),
            'Design decision',MODEL+'#'+decision)
        edge(decision,names['Section/decisions'],'Design','Decisions')
    # Include the approved decision cited by both the ledger and the chart
    # without treating an architecture document as a file under contracts/.
    governing = dict(docs)
    refs = {ref.split('#')[0] for row in proof['requirements'] for ref in row['contract_refs']}
    refs.update(path for rule in y['transitions'] for path in rule['contract_paths'])
    for path in sorted(refs-governing.keys()):
        require(path.startswith('docs/decisions/'), 'Unindexed governing document '+path)
        title = (ROOT/path).read_text().splitlines()[0].lstrip('# ')
        governing[path] = add('model','ADR','Decision/'+path,title,'Architecture decision',path)

    def record_evidence(code, row):
        for path in row['evidence']:
            key = 'Evidence/'+path
            if key not in names:
                add('proof','EVID',key,Path(path).name,'Evidence record',path,
                    'Review the recorded scope and result before applying this evidence.')
            edge(code,names[key],'Evidence records','Recorded for')

    def assignment(row):
        return 'Owner · '+row['owner']+'\nReviewer · '+row['reviewer']

    for group,title in [('tasks','Implementation task'),('subtasks','Implementation subtask'),
                        ('proof_specs','Proof specification'),('vision_proofs','Design proof')]:
        for r in ledger[group]:
            key = r['id']
            note = assignment(r) if 'owner' in r else ''
            if r.get('review_status'):
                note += '\nReview · '+r['review_status']
            add('proof',None,key,r.get('title',key),title,MODEL+'#'+key if group=='vision_proofs' else LEDGER,
                note,r['status'])
            record_evidence(key,r)
    for task in ledger['tasks']+ledger['subtasks']:
        code = task['id']
        if task.get('parent'):
            edge(code, task['parent'],'Parent task','Subtasks')
        for predecessor in task['depends_on']:
            edge(code,predecessor,'Depends on','Dependent tasks')
        for target in task['required_proofs']:
            edge(code,target,'Required proofs','Implementation tasks')
    for spec in ledger['vision_proofs']:
        for task in spec['tasks']:
            edge(spec['id'],task,'Implementation tasks','Design proofs')
    for failure, tasks in ledger['failure_task_map'].items():
        code = add('proof','FAIL','Failure/'+failure,failure,'Original failure',LEDGER)
        for task in tasks:
            edge(code,task,'Assigned tasks','Original failures')
    for r in proof['requirements']:
        code = r['id']
        item = graph.items[code]
        item['note'] = ('Enforced at '+r['enforcement_boundary']+'\n'+assignment(r)
                        +'\nReview · '+(brief(r['review']) if r['review'] else 'No review recorded')
                        +'\n'+item['note'])
        item['status'] = r['status']
        record_evidence(code,r)
        if r['decision_dependency']:
            edge(code,r['decision_dependency'],'Decision dependency','Dependent requirements')
        for ref in r['contract_refs']:
            edge(code,governing[ref.split('#')[0]],'Governing documents','Requirements')
        for binding in r['production_bindings']:
            ref = add('code','PROD',production_key(code,binding),binding['symbol'],'Production binding',
                      binding_source(binding,'symbol'),binding['boundary']+'\n'+binding['entry_point'],
                      'Recorded binding')
            edge(code,ref,'Production bindings','Requirement')
        for task in r['tasks']+r['proof_ids']:
            edge(code,task,'Tasks and proofs','Requirements')
        for case in r['test_cases']:
            case_id = add('proof',None,case['id'],case['expectation'],case['kind'].capitalize(),
                          binding_source(case['binding'],'selector') if case['binding'] else LEDGER,
                          brief(case['binding']) if case['binding'] else 'No test binding recorded.',
                          bound_status(case['binding']))
            edge(code,case_id,'Test cases','Requirement')
    for gate in proof['gate_impact']:
        for test in gate['acceptance_items']:
            code = add('proof','G'+str(gate['gate']),'Gate/'+test['id'],test['id']+' · '+test['title'],
                       'Gate acceptance',gate['acceptance_source'],', '.join(test['original_task_ids'])+'\n'+test['rationale'],
                       test['disposition'])
            record_evidence(code,test)
            if test.get('review'):
                graph.items[code]['note'] += '\nReview · '+brief(test['review'])
            for rid in test['requirement_ids']:
                edge(code, rid, 'Requirements','Gate acceptance')
    for group, prefix in [('events','EVT'),('guards','GRD'),('effects','EFF'),('regions','REG'),
                          ('facts','FACT'),('types','TYPE'),('wire_bindings','BIND')]:
        for key, info in y[group].items():
            add('rules', prefix, group+'/'+key, key,'YAML '+group,CHART+'#/'+group+'/'+key,brief(info))
    for key in y['wire_bindings']:
        edge('CO-R001',names['wire_bindings/'+key],'YAML declarations','Authoring requirement')
    for name, value in y['facts'].items():
        edge(names['facts/'+name],names['types/'+value],'Type','Facts')
    for name, event in y['events'].items():
        code = names['events/'+name]
        wire = names.get('UCTP/'+event['source'])
        if wire:
            edge(code,wire,'Normalized from','Normalized events')
        for value in event['fields'].values():
            edge(code,names['types/'+value],'Field types','Events')
    for rule in y['transitions']:
        code = names[rule['id']]
        edge(code, names['events/'+rule['on']], 'Trigger','Selectors')
        edge(code, rule['proof'], 'Proof','Selectors')
        for group, key in [('guards','guards'),('effects','emit')]:
            for name in rule[key]:
                edge(code,names[group+'/'+name],group.capitalize(),'Selectors')
        for name in sorted(set(rule['from']) | set(rule['assign'])):
            edge(code,names['regions/'+name], 'Regions','Selectors')
        for path in rule['contract_paths']:
            edge(code,governing[path],'Governing documents','YAML rules')
        graph.items[code]['note'] += '\nFrom '+brief(rule['from'])+'\nAssign '+brief(rule['assign'])
    for guard, expression in y['guards'].items():
        for operand in (expression['left'], expression['right']):
            if isinstance(operand,str) and operand.startswith('fact.'):
                edge(names['guards/'+guard],names['facts/'+operand[5:]],'Facts','Guards')
    for req in mapping['http']:
        code = add('wire','HTTP','Http/'+req['operationId'],req['method']+' '+req['path'],
                   'HTTP route',req['registration'],req['operationId']+'\n'+req['handler']+'\n'+req['service'])
        for key,r in rows.items():
            if r['source']==req['openapi'] or key.startswith('HTTP/'+req['operationId']+'/'):
                edge(code,names[key],'HTTP contract','Registered route')
    for n, (key, variant) in enumerate((k,v) for k,f in journal.items() for v in f['variants']):
        parts = variant['checkpoints']
        costs = [1+int(item['addressed']) for item in parts]
        require(all(w <= 2 for w in costs), key)
        text = variant['why']+'\n'+journal[key]['live']
        for i, part in enumerate(parts):
            text+= f'\n{i+1}. {part["phase"]} · {costs[i]} INSERT'+('s' if costs[i]>1 else '')+' · '+part['fact']
        code = add('storage','JRN','Journal/'+key+'/'+variant['id'],variant['branch'],'Journal path',
                   PLAN+'#/flows/'+key+'/variants/'+str(journal[key]['variants'].index(variant)),text,
                   f'{len(parts)} appends · {sum(costs)} writes planned')
        edge(code,names['TX/'+key],'Transaction','Journal paths')
    rules = re.findall(r'^\| \[(OPS-\d+)\]\(\.\./\.\./(.+?)#L(\d+)\) \| (.*?) \| (.*?) \|$',
                       MASTER.with_suffix('.md').read_text(),re.M)
    headings = ('Ownership', 'One atomic append', 'Commit boundary', 'Separate checkpoints',
                'Disposition', 'Authority', 'Recovery', 'Private custody', 'Evidence')
    expected = {f'OPS-{n:03}': f'**{heading}.**' for n,heading in enumerate(headings,1)}
    expected['OPS-010'] = 'A notice is a hint'
    require([r[0] for r in rules]==list(expected),'Review the ten common journal rules')
    operations = (ROOT/'contracts/connect-operations.md').read_text().splitlines()
    for code,path,line,title,counter in rules:
        require(path=='contracts/connect-operations.md' and 0<int(line)<=len(operations)
                and operations[int(line)-1].startswith(expected[code]), 'Stale obligation link '+code)
        add('storage', None, code,title,'Runtime obligation',path+':'+line,'Counterexample · '+counter)
        edge(code,docs[path],'Contract','Runtime obligations')
        edge(code,'VC-D05','Design decision','Runtime obligations')
    for tx in journal:
        for rule in rules:
            edge(names['TX/'+tx],rule[0],'Review applicability','Transaction scope')
    for language, ext in [('rust','rs'),('typescript','ts'),('python','py')]:
        base = 'contracts/sdk-api/'+language+'/'
        for sample in ('outline','negative'):
            edge(docs[base+sample+'.'+ext],docs[base+'contract.'+ext],
                 'Language contract','Positive fixture' if sample=='outline' else 'Negative fixture')
    inventories = {}
    sources = read(OUT/'functions.json')
    for file,data in sources.items():
        require(hashlib.sha256((ROOT/file).read_bytes()).hexdigest()==data['sha256'],
                'Re-index changed functions in '+file)
    for key, r in rows.items():
        src = names[key]
        kind = r['kind']
        path = r['source'].split('#')[0].split(':')[0]
        if kind=='SQL table':
            if path not in inventories:
                inventory = add('storage','DDL','Schema/'+path,Path(path).name,
                                'Schema source',path,'Review actual writer coverage and schema currency separately.')
                inventories[path] = inventory
                edge(inventory, 'ALIGN-033', 'Inventory review', 'Schema sources')
            edge(src,inventories[path],'Schema source','Tables')
            if r['title'] in ('durable_journal_facts','durable_journal_deliveries'):
                edge(src,'OPS-002','Append budget','Journal tables')
        if path in docs and kind!='Artifact':
            edge(src,docs[path],'Document','Items')
        for f in strings(r['flows']):
            edge(src,names['TX/'+f], 'Primary transaction' if kind=='SDK method' else 'Transaction scope',kind)
        for method in strings(r['methods']):
            if kind!='Action':
                edge(src,names['SDK/'+method],'SDK route' if kind.startswith('Call') else 'SDK scope',kind)
        if kind=='SDK method':
            spec = next(x for x in read('contracts/sdk-gate-6-api.json')['methods'] if x['id']==key[4:])
            edge(src,names['UCTP/'+spec['canonical_type']], 'UCTP command','SDK method')
            graph.items[src]['note'] = 'Result · '+spec['await_result']+'\n'+r['note']
        if kind=='Contract field' and key.startswith('Field/SDK/'):
            if key.startswith('Field/SDK/session_codec_reconciliation/'):
                for method in strings(r['methods']):
                    spec=next(v for v in read('contracts/sdk-gate-6-api.json')['methods'] if v['id']==method)
                    edge(src,names['UCTP/'+spec['canonical_type']],'Command scope','Bound fields')
                for name in ('ORCH-SESSION-UPDATE/renegotiate','ORCH-SESSION-UPDATE/applied'):
                    target=names[name]
                    require(graph.items[target]['kind']=='YAML v3','Stale codec policy rule '+name)
                    edge(src,target,'Policy selectors','Codec fields')
            elif key.startswith('Field/SDK/session_snapshot/') or '/continuation/commands/' in r['source']:
                for method in strings(r['methods']):
                    spec=next(v for v in read('contracts/sdk-gate-6-api.json')['methods'] if v['id']==method)
                    wire=names['UCTP/'+spec['canonical_type']]
                    edge(src,wire,'Command scope','Bound fields')
                    for target in graph.links[wire].get('Current selectors',[]):
                        require(graph.items[target]['kind']=='YAML v3','Stale field selector '+target)
                        edge(src,target,'Command selectors','Bound fields')
        if kind=='Gap':
            graph.items[src]['note'] = next(x['first'] for x in read(DOC/'connect-contract-gaps.json') if x['id']==key)+' · '+graph.items[src]['note']
        for ref in dict.fromkeys([r['source'], *strings(r['refs'])]):
            if not (match := re.fullmatch(r'((?:crates|sdk)/.+\.(rs|py|ts)):(\d+)',ref)):
                continue
            file, ext, n = match.groups()
            site, calls = sources[file]['sites'][n]
            if kind.startswith('Call · ') and ext == 'rs' and ref == r['source']:
                # Branch links may name another function. The primary link
                # must land inside the Rust function printed on the step.
                check_rust_step(key, r['title'], ref, site)
            if not site:
                if file=='crates/connect-client/src/sdk/ids.rs' and kind=='Rust SDK':
                    # Literal methods inside macro_rules! remain token trees to the parser.
                    # rust_methods() enumerates the concrete types at each invocation.
                    owner, method = r['title'].split('.')
                    require('pub fn '+method+'(' in (ROOT/file).read_text().splitlines()[int(n)-1],
                            'Missing macro accessor '+key)
                    code = add('code','RS',file+'#'+owner+'::'+method,owner+'::'+method,
                               'Rust function',ref,'Generated by the SDK identifier or revision macro.')
                    edge(src,code,'Source function','Rust SDK')
                continue
            start,end,fn = site
            ident = file+'#'+fn
            if ident not in names:
                add('code', ext.upper(), ident, fn.replace('CanonicalCalls::', 'canonical_calls! → '), {'rs':'Rust','py':'Python','ts':'TypeScript'}[ext]+' function',
                    file+':'+str(start),f'Definition spans lines {start}–{end}.')
            code = names[ident]
            relation = 'Source function'
            if kind=='SDK method':
                relation = 'Lower-level command' if r['status']=='Open' else 'SDK implementation'
            edge(src,code,relation,'SDK method' if kind=='SDK method' else kind)
            graph.items[code].setdefault('sites',{})[n] = calls
    # Add the reverse edges as part of the same validation graph. A profile
    # has a specific selector and never inherits every rule in the transaction.
    for variant in read(DOC/'connect-preparation-bindings.json'):
        src=names['Prepare/'+variant['profile']]
        rule=names[variant['selector']]
        require(graph.items[rule]['kind']=='YAML v3','Historical preparation selector '+src)
        edge(src,rule,'Preparation selector','Preparation variant')
        edge(src,names['UCTP/connection.offer'],'Adapter exchange','Preparation variant')
        edge(src,names['UCTP/'+variant['owner']],'Owning command','Preparation variant')
        edge(src,'ALIGN-041','Review finding','Preparation variants')
        for field,bindings in [('Producer',variant['entries']),('Receiver',[variant['server']])]:
            for path,symbol in bindings:
                line=binding_source({'path':path,'symbol':symbol},'symbol').rsplit(':',1)[1]
                site,_=sources[path]['sites'][line]
                require(site and path+'#'+site[2] in names,'Unindexed preparation '+path+' '+symbol)
                edge(src,names[path+'#'+site[2]],field,'Preparation variant')
        for path,symbol in variant['checks']:
            ref=binding_source({'path':path,'symbol':symbol},'symbol')
            case=regression_key(path,symbol).replace('Regression/', 'PreparationCheck/', 1)
            if case not in names:
                add('proof','PCHECK',case,symbol,'Preparation assertion',ref,
                    'Check the named test result before qualification.','Reference')
            edge(src,names[case],'Preparation checks','Preparation variant')
    # A renamed function leaves a navigable historical number. A broken
    # anchor or an unreviewed deletion still fails Numbers.verify().
    for file, former, current in (
        ('crates/connect-store/src/runtime_membership/bindings.rs', 'Index::reserve_route', 'Index::claim_route'),
        ('crates/connect-store/src/peer_authority/runtime_replacement/controller.rs', "Subject<'a>::receipt_generation", "Subject<'a>::resident_grant"),
        ('crates/connect-service/src/canonical_native_streams/projection.rs', 'captured_projection', 'committed_projection'),
        ('crates/connect-service/src/canonical_native_streams/projection.rs', 'controller_projection', 'committed_projection'),
        ('crates/connect-client/src/sdk/helper/managed/events.rs', 'Reader::new', 'Slot::new'),
        ('crates/connect-client/src/sdk/helper/managed/events.rs', 'Reader::poll', 'Reader::wait'),
        ('crates/connect-session-runtime/src/membership/lifecycle/staging.rs', 'Owner::precommit', 'Owner::reserve_commit'),
        ('crates/connect-client/src/sdk/operation.rs', 'conversation_only', 'conversation_scope'),
    ):
        target = names[file+'#'+current]
        prior = add('code','RS',file+'#'+former,former,'Former function name',graph.items[target]['source'],
                    'Follow the replacement for the current implementation.', 'Historical')
        edge(prior,target,'Replacement','Former name')
    # A source move keeps its published number and links to the new definition.
    for previous, current, note in (
        ('crates/connect-store/src/messages/journal/read.rs#maximum',
         'crates/connect-store/src/messages/journal/read.rs#history_bounds',
         'Compute the combined high watermark using the mounted history index, or use the unmounted SQL reader.'),
        ('crates/connect-store/src/messages/journal/read.rs#legacy_cursor',
         'crates/connect-store/src/messages/journal/read.rs#State::history_bounds',
         'Map the shared cursor to an unconsumed historical prefix in the requested Conversation.'),
        ('crates/connect-store/src/events/snapshots.rs#capture',
         'crates/connect-store/src/events/snapshots.rs#read_sources',
         'The snapshot capture wrapper remains in fixtures. The installed reader calls read_sources directly.'),
        ('crates/connect-store/src/conversation_control.rs#create',
         'crates/connect-store/src/membership/journal/opening.rs#open',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/messages.rs#write',
         'crates/connect-store/src/messages/journal/command.rs#Store::commit_message',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/messages.rs#write_members',
         'crates/connect-store/src/messages/journal/command.rs#Store::prepare_message',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/membership/control.rs#apply',
         'crates/connect-store/src/membership/journal/command.rs#stage',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/membership/mutations.rs#apply',
         'crates/connect-store/src/membership/journal/command.rs#decide',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/membership/mutations.rs#emit',
         'crates/connect-store/src/membership/journal.rs#Decision::fact',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/events/journal.rs#append_member_events',
         'crates/connect-store/src/membership/journal/events.rs#extend_history',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/membership/mutations.rs#stop_presence',
         'crates/connect-store/src/authority_writer_boundary/route_changes.rs#State::stage_membership',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/conversation_control.rs#close',
         'crates/connect-service/src/session_runtime/membership_journal/close_journal/driver.rs#Writer::append_close',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/sessions.rs#ensure_conversation_closable',
         'crates/connect-service/src/session_runtime/membership_journal/close_journal/driver.rs#Writer::reserve_close',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/recipient_receipts.rs#set_preferences',
         'crates/connect-store/src/messages/journal/rule.rs#preferences',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/recipient_receipts.rs#acknowledge',
         'crates/connect-store/src/messages/journal/rule.rs#State::report',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/transitions/native_streams/data.rs#accept',
         'crates/connect-store/src/transitions/native_streams/data.rs#stage',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-service/src/session_runtime/replace_wiring.rs#open_and_recover',
         'crates/connect-service/src/session_runtime/replace_wiring.rs#recover',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-service/src/session_runtime/membership_journal/end_attempt.rs#issue',
         'crates/connect-service/src/session_runtime/membership_journal/end_attempt.rs#issue_bound',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/messages/journal.rs#State::decision',
         'crates/connect-store/src/messages/journal/rule.rs#State::report',
         'The installed path uses the linked journal or runtime owner. The previous entry is retained for traceability.'),
        ('crates/connect-store/src/session_control.rs#emit_transition_inner',
         "crates/connect-store/src/events/session_journal.rs#SessionJournal<'_>::append",
         'The addressed event uses the common Session journal.'),
        ('crates/connect-store/src/transitions/native_streams/ice.rs#prepare',
         'crates/connect-store/src/transitions/native_streams/ice.rs#admit',
         'Restart admission now captures the original and seals the candidate.'),
        ('crates/connect-store/src/transitions/native_streams/ice.rs#accept',
         'crates/connect-store/src/transitions/native_streams/ice.rs#admit',
         'The admission fact also supplies accepted state.'),
        ('crates/connect-store/src/transitions/native_streams/ice.rs#complete',
         'crates/connect-store/src/transitions/native_streams/ice.rs#settle',
         'The original worker settles the candidate generation from evidence.'),
        ('crates/connect-store/src/artifacts.rs#begin',
         'crates/connect-store/src/artifacts/command.rs#mutate',
         'The shared command checks the current object generation before committing.'),
        ('crates/connect-store/src/artifacts.rs#append',
         'crates/connect-store/src/artifacts/command.rs#mutate',
         'The shared command checks the current object generation before committing.'),
        ('crates/connect-store/src/artifacts.rs#finish',
         'crates/connect-store/src/artifacts/command.rs#mutate',
         'The shared command checks the current object generation before committing.'),
        ('crates/connect-store/src/artifacts.rs#delete',
         'crates/connect-store/src/artifacts/command.rs#mutate',
         'The shared command checks the current object generation before committing.'),
        ('crates/connect-durable/src/session_invitees.rs#write',
         'crates/connect-durable/src/session_invitees.rs#Book::apply',
         'Invitation facts now advance the Rust book on commit and replay.'),
        ('crates/connect-store/src/transitions/received_dtmf.rs#require_source_replay',
         'crates/connect-store/src/session_signal.rs#Receipt::telephone_replay',
         'The signal ledger now checks the original telephone observation and recipient set.'),
        ('crates/connect-service/src/canonical_session_codecs/runtime.rs#Runtime::issue_codec_jobs',
         'crates/connect-service/src/canonical_session_codecs/aggregate/coordinator.rs#Runtime::issue_codec_jobs',
         'Moved to the codec aggregate coordinator.'),
        ('crates/connect-session-runtime/src/connection/signal.rs#select',
         'crates/connect-orchestration/src/typed/signal.rs#select',
         'Moved to the shared chart crate, so the Store and the runtime make one signal decision.'),
        ('crates/connect-durable/src/session_journal.rs#crate::Durable::append_confirmed_movement',
         'crates/connect-durable/src/movement.rs#Durable::append_confirmed_movement',
         'Moved to the shared movement sequence and transaction implementation.'),
        ('crates/connect-store/src/tasks/budget.rs#outstanding',
         'crates/connect-store/src/tasks/budget.rs#fold',
         '8f7c8ca7a: cold reconstruction of outstanding work moved into the one Rust journal capacity budget. Pending review under ALIGN-050.'),
        ('crates/connect-store/src/tasks/budget.rs#journal_usage',
         'crates/connect-store/src/tasks/budget.rs#occupancy',
         '8f7c8ca7a: admissions read the resident Rust budget count instead of counting SQLite. Pending review under ALIGN-050.'),
        ('crates/connect-service/src/session_runtime/membership_journal.rs#Turn::stage',
         'crates/connect-service/src/session_runtime/membership_journal.rs#Turn::stage_bound',
         '303dab80b: production staging is Turn::stage_bound; Turn::stage remains a test-only wrapper.'),
        ('crates/connect-session-runtime/src/handoff/transfer.rs#Handoffs::handoff',
         'crates/connect-service/src/canonical_handoff.rs#Runtime::apply_handoff',
         'Only tests call Handoffs::handoff. The server runs Runtime::apply_handoff.'),
        ('crates/connect-service/src/session_runtime/offer_journal/delivery.rs#Open::retire',
         'crates/connect-service/src/session_runtime/offer_journal/delivery.rs#Open::retire_with',
         '1738c1dcf: the server records retirement in Open::retire_with; Open::retire remains a test-only wrapper.'),
        ('crates/connect-service/src/canonical_invitations/callers.rs#Service::relay_session_decision',
         'crates/connect-service/src/canonical_invitations/callers.rs#crate::canonical_runtime::Runtime::relay_session_decision',
         'The relay of an invitation decision moved from the Service to the canonical Runtime, so a decision made anywhere is told.'),
        ('crates/connect-service/src/canonical_received_dtmf.rs#metadata',
         'crates/connect-service/src/canonical_native_dtmf/wait.rs#metadata',
         'Moved: sent and received tones wait for the same contended lookup in one place.'),
        ('crates/connect-service/src/canonical_webrtc/streams.rs#Runtime::webrtc_stream',
         'crates/connect-service/src/canonical_native_streams/engine.rs#Runtime::rtc_command_installed',
         'd7ccf88b0: the old path of browser stream commands is removed. Runtime::native_stream takes them after Runtime::rtc_command_installed.'),
        ('crates/connect-session-runtime/src/membership/lifecycle/staging/proposal.rs#Proposal::check_base',
         'crates/connect-session-runtime/src/membership/lifecycle/staging/proposal.rs#Proposal::check_written',
         '055a1420b: the check of what the journal already holds moved to check_written. check_base remains as the wrapper that first refuses a Session the server fenced for its end.'),
        ('crates/connect-service/src/canonical_native_streams/control.rs#Armed::settle_held',
         'crates/connect-service/src/canonical_native_streams/control.rs#Armed::settle',
         'f3e5e3a9: Armed::settle saves through Armed::attempt and publishes; a result that cannot be saved yet is owed and answered first. settle_held is gone.'),
        ('crates/connect-service/src/session_runtime/membership_journal/withdrawal.rs#Writer::withdraw',
         'crates/connect-service/src/session_runtime/membership_journal/withdrawal.rs#Writer::withdraw_before',
         'Item 5 (a removal right after a handoff): the propagation moved to withdraw_before, which also takes the next provisioning. Writer::withdraw remains as the wrapper without one.'),
    ):
        active = names[current]
        former = add('code','RS',previous,previous.split('#')[1],'Former function name',
                     graph.items[active]['source'],note, 'Historical')
        edge(former,active,'Replacement','Former name')
    witness = docs['contracts/sdk-api/rust/participant_surface.rs']
    problems = docs['contracts/fixtures/problem-status-kinds.json']
    for finding in ('ALIGN-034', 'ALIGN-037'):
        edge(problems, finding, 'Checks binding', 'Shared error fixture')
    edge(witness, 'ALIGN-045', 'Checks binding', 'Compile witness')
    for method in ('conversation.snapshot', 'session.reject', 'session.cancel'):
        edge(witness, names['SDK/'+method], 'Shared method', 'Compile witness')
    # A change cross-reference is not a CO-R binding or a behavior result.
    # Keep these edges separate from the route and test ownership graphs.
    report = 'docs/developer/connect-runtime-change-review.json'
    manifest = read(ROOT / report)
    for code, group in manifest['reviews'].items():
        add('proof', None, code, group['title'], 'Change review',
            'docs/developer/connect-runtime-edit-plan.html#' + code,
            'Remaining verification · ' + group['remaining'], 'Review')
        for field in ('transactions', 'requirements', 'obligations', 'findings', 'methods', 'functions'):
            for target in group[field]:
                edge(code, target, 'Reviewed ' + field, 'Change reviews')
        # Passive physical observations and signed DTMF have no shared
        # SDK method. Preserve the frozen chart and index the profile here.
        for target in group.get('profile', []):
            edge(code, target, 'Reviewed profile', 'Change reviews')
        for path, case in group['checks']:
            key = regression_key(path, case)
            if key not in names:
                # Isolated Rust tests may repeat the name in a child-process filter.
                symbol = f'fn {case}(' if path.endswith('.rs') else case
                source = binding_source(dict(path=path, symbol=symbol), 'symbol')
                add('proof', 'RTEST', key, case, 'Regression reference', source,
                    'Check execution and remaining scope in the service verification notes.', 'Reference')
            edge(code, names[key], 'Regression references', 'Change reviews')
    # A retired test stays on the page under its number and points to the
    # tests that took over. It has no outcome and is assigned to no finding.
    for ref, entry in retired(numbers.data).items():
        key = numbers.data['RTEST'][int(ref[6:])-1]
        heirs = []
        for path, case in entry.get('successors', ()):
            require(regression_key(path, case) in names, 'A successor of a retired test is in no change review: ' + case)
            heirs.append(names[regression_key(path, case)])
        require(key not in names, 'A retired test is still declared: ' + key)
        add('proof', 'RTEST', key, key.split('#', 1)[1], 'Retired regression reference',
            graph.items[heirs[0]]['source'] if heirs else 'scripts/runtime_validation_receipts.py',
            ' '.join((entry['reason'], entry.get('gone', ''), 'Ruled: ' + entry['ruled'])).replace('  ', ' '), 'Retired')
        for heir in heirs:
            edge(ref, heir, 'Replaced by', 'Replaces')
    for code, entry in read(DOC/'connect-runtime-active-batch.json').items():
        for check in entry['checks']:
            edge(code, check, 'Assigned regressions', 'Required by findings')
    for ref, (status, scope) in validate_receipts(manifest, numbers.data).items():
        if ref not in graph.items:
            # The run happened, but no review counts it as proof of the server.
            path, case = references(numbers.data)[ref]
            symbol = f'fn {case}(' if path.endswith('.rs') else case
            source = binding_source(dict(path=path, symbol=symbol), 'symbol')
            require(ref in UNUSED_IN_SERVER, 'A run that no review counts: ' + ref)
            add('proof', 'RTEST', numbers.data['RTEST'][int(ref[6:])-1], case, 'Regression reference', source, '', 'Reference')
        if ref in UNUSED_IN_SERVER:
            scope += '. It proves nothing about the server'
            edge(ref, names[UNUSED_IN_SERVER[ref]], 'Function under test', 'Unit tests')
        graph.items[ref].update(status=status, note=scope + '. See service verification for the limits of this run.')
    for wire in mapping['wire']:
        for check in wire.get('profile', {}).get('checks', []):
            edge(names['UCTP/'+wire['verb']], check, 'Required checks', 'Wire claims')
    for name, item in read(DOC/'connect-sdk-routes.json')['session.invite']['variants'].items():
        code = names['Invite/'+name]
        edge(code,'WIRE-013','UCTP command','Invitation variant')
        edge(code,item['action'],'Model action','Invitation variant')
        edge(code,item['route'],'SDK entry step','Invitation variant')
        edge(code,'BRG-007','Managed wrapper','Invitation variant')
        for target in item['functions']:
            edge(code,target,'Variant implementations','Invitation variant')
        for target in item['selectors']:
            edge(code,target,'Admission selectors','Invitation variant')
        for target in [*item['declarations'],'C160-089','C126-204']:
            edge(code,target,'SDK contract','Invitation variant')
        if name == 'extend':
            for n in range(117,124):
                edge(code,f'C160-{n:03}','SDK contract','Invitation variant')
    for rule in ('YAML-043','YAML-098','YAML-099','YAML-093'):
        edge('CHANGE-21',rule,'Activation and grace','Movement prerequisite')
    # Compatibility chart rows retain their historical contract paths.
    # Track the current signal custody contract as a separate review edge.
    for rule in ('YAML-107', 'YAML-109'):
        edge(rule, 'C123', 'Signal profile', 'Profile rules')
    graph.verify()
    numbers.verify()
    return graph



def encode(items):
    return json.dumps(items, ensure_ascii=False, separators=(',',':')).replace('<', r'\u003c')


def outputs(index):
    items = index.items
    yield REGISTER, json.dumps(index.numbers.data, ensure_ascii=False, indent=2)+'\n'
    yield OUT/'items.js', 'const validationItems = {\n'+',\n'.join(
        encode(k)+':'+encode(v) for k,v in items.items())+'\n};\n'
    csvfile = io.StringIO(newline='')
    w = csv.writer(csvfile, lineterminator='\n')
    w.writerow(['code','page','kind','title','original','status','source','relationships','description'])
    for code,v in items.items():
        row = [code, 'validation/'+v['page']+'.html#'+code, v['kind'],v['title'],v['original'],v['status'],
               v['source'],encode(v['links']),'\n'.join(line.rstrip() for line in v['note'].splitlines())]
        w.writerow(["'"+x if x.startswith(('=','+','-','@')) else x for x in row])
    yield MASTER.with_suffix('.csv'),csvfile.getvalue()
    template = (ROOT/'scripts/top-down-template.html').read_text()
    for page,(title,description) in PAGES.items():
        base = 'validation/' if page=='home' else ''
        parent = '' if page=='home' else '../'
        links = []
        for slug,(caption,_) in PAGES.items():
            href = (parent+'connect-top-down-validation.html' if slug=='home' else base+slug+'.html')
            links.append('<a href="'+href+'"'+(' aria-current="page"' if page==slug else '')+'>'+caption+'</a>')
        out = template
        for field,value in dict(page=page,base=base,parent=parent,title=title,description=description,
                                links='\n'.join(links)).items():
            out = out.replace('@@'+field+'@@',value)
        yield (MASTER.with_suffix('.html') if page=='home' else OUT/(page+'.html')),out


def check_index(index):
    validate_ledger_and_yaml(index)
    counts = defaultdict(int)
    for key,item in index.items.items():
        counts[item['kind']] += 1
        require(any(item['links'].values()), 'Unlinked item '+key)
        if item['kind'].startswith('Call · '):
            require(item['links'].get('Source function') and item['links'].get('SDK route'),
                    'Missing implementation step '+key)
        if item['kind']=='Action':
            require(item['links'].get('Governing text') and item['links'].get('Noun'),
                    'Missing action authority '+key)
        if item['kind']=='SDK method':
            links = item['links']
            if item['status']=='Open':
                require('SDK implementation' not in links, 'False SDK coverage '+key)
            else:
                roles = sorted(index.items[k]['kind'] for k in links['SDK implementation'])
                require(roles==['Python function','Rust function','TypeScript function','TypeScript function'],
                        'Review SDK source languages '+key)
                actual = [index.items[k]['source'] for k in links['SDK implementation']]
                require(any('/browser' in x for x in actual) and any('/node_' in x for x in actual),
                        'Require browser and Node sources '+key)
    for kind,n in [('VoIP 3 noun',6),('Action',21),('SDK method',28),('YAML v3',263),('Historical rule',35),
                   ('Transaction',27),('Journal path',67),('Contract file',174),('Gate acceptance',93),
                   ('Wire',70),('HTTP route',29),('Requirement',63)]:
        require(counts[kind]==n, f'Review {kind} inventory {counts[kind]}')
    return counts


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--write',action='store_true')
    p.add_argument('--allocate',action='store_true',help='Append reviewed new identifiers, never renumber existing ones')
    p.add_argument('--self-test',action='store_true')
    p.add_argument('--sdk-results', help='Verify the installed G6-070 SDK run against this commit')
    p.add_argument('--strict',action='store_true',help='Require behavior qualification in the underlying master')
    args = p.parse_args()
    require(not args.allocate or args.write,'Use --allocate with --write')
    subprocess.run([sys.executable,'-B',str(ROOT/'scripts/check-contract-master.py')],cwd=ROOT,check=True)
    index = build(Numbers(args.allocate))
    counts = check_index(index)
    for path,content in outputs(index):
        if args.write:
            path.write_text(content)
        require(path.read_text()==content,'Stale '+path.name)
    if args.self_test:
        self_test_ledger_and_yaml(index)
        for code,group in [('SDK-001','SDK implementation'),('VOIP-001','Noun'),('TX-001','Journal paths'),
                           ('CO-R001','Test cases'),('CHANGE-09','Regression references'),
                           ('ALIGN-004','Assigned regressions'),
                           (index.links['ALIGN-004']['Assigned regressions'][0], 'Required by findings')]:
            removed = index.links[code].pop(group)
            try:
                index.verify()
                check_index(index)
            except ValueError:
                pass
            else:
                raise ValueError('Accepted broken link '+group)
            index.links[code][group] = removed
        print('Rejected five missing function, noun, checkpoint, test and review relationships.')
    print(f'{len(index.items)} numbered items in eight linked chapters. '+
          ', '.join(f'{counts[lang+" function"]} {lang}' for lang in ('Rust','TypeScript','Python'))+
          ' function definitions. Document integrity only.')
    if args.strict or args.sdk_results:
        flags = ['--strict'] if args.strict else []
        if args.sdk_results:
            flags += ['--sdk-results', args.sdk_results]
        raise SystemExit(subprocess.run([sys.executable, '-B', str(ROOT/'scripts/check-contract-master.py'),
                                         *flags], cwd=ROOT).returncode)


if __name__=='__main__':
    main()
