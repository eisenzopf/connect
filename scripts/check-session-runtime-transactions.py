#!/usr/bin/env python3
"""Check the offline Session transaction map against its sources, without building Rust."""

from collections import Counter
from functools import lru_cache
import json
from pathlib import Path
import re
import runpy

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / 'docs/developer'
PAGE = DOCS / 'session-runtime-transactions.html'


def check(condition, message):
    if not condition:
        raise ValueError(message)


def same(label, actual, expected):
    have, want = Counter(actual), Counter(expected)
    check(have == want, f'{label}: missing {list((want-have).elements())}, extra {list((have-want).elements())}')


@lru_cache(None)
def source(path):
    check(not Path(path).is_absolute() and '..' not in Path(path).parts, f'Invalid repository path {path}')
    target = ROOT / path
    check(target.is_file(), f'Missing source {path}. For .deps links run scripts/prepare-dependencies.sh first.')
    return target.read_text().splitlines()


def reference(path, line=None, symbol=None):
    lines = source(path)
    if line:
        n = int(line)
        check(1 <= n <= len(lines), f'Broken line link {path}:{line}')
        if symbol:
            name = re.split(r'::|\.', symbol)[-1]
            check(any(name in row for row in lines[max(0, n-3):n+2]), f'Stale {symbol} at {path}:{line}')


@lru_cache(None)
def read(path):
    return json.loads((ROOT / path).read_text())


REVIEWED = {
    'auth.bye', 'conversation.close', 'session.invite', 'session.accept', 'session.reject',
    'session.cancel', 'session.update', 'connection.ice-candidate', 'stream.active-speaker',
    'message.read', 'message.history', 'dtmf.received', 'session.consult', 'session.handoff',
    'session.observation', 'session.consult.return', 'handoff.published', 'handoff.received',
    'handoff.presented', 'operation.updated',
}


def wire_fields(wire):
    """Match the complete registry and HTTP mirror, including nested variants.

    A named source test is a review link. It never grants a behavior pass.
    """
    schema = read('contracts/schemas/uctp-envelope-2.schema.json')
    mirror = read('contracts/openapi-canonical-http.json')['components']['schemas']

    def canonical(value):
        if isinstance(value, list):
            return [canonical(v) for v in value]
        if isinstance(value, dict):
            return {k: canonical(v) for k, v in value.items()}
        if isinstance(value, str) and value.startswith('#/components/schemas/Wire'):
            return '#/$defs/' + value.removeprefix('#/components/schemas/Wire')
        return value

    definitions = schema['$defs']
    same('Canonical HTTP wire definitions',
         (k.removeprefix('Wire') for k in mirror if k.startswith('Wire')), definitions.keys())
    for name, definition in definitions.items():
        check(canonical(mirror['Wire' + name]) == definition, 'Changed UCTP field or variant ' + name)
    check(canonical(mirror['Envelope']) == {
        k: v for k, v in schema.items() if k not in ('$id', '$schema', '$defs')
    }, 'Canonical HTTP envelope variants differ from UCTP')

    payloads = {}
    for rule in schema['allOf']:
        ref = rule['then'].get('properties', {}).get('payload', {}).get('$ref')
        if not ref:  # Extra conditional constraints are covered by the envelope comparison.
            continue
        verb = rule['if']['properties']['type']['const']
        check(verb not in payloads and ref.startswith('#/$defs/'), 'Ambiguous payload ' + verb)
        payloads[verb] = ref.removeprefix('#/$defs/')
    same('Wire payload bindings', (row['verb'] for row in wire), payloads.keys())
    same('Profile review coverage', (row['verb'] for row in wire if row.get('profile')), REVIEWED)
    output = {}
    for row in wire:
        verb = row['verb']
        name = payloads[verb]
        definition = definitions[name]
        required = set(definition.get('required', []))
        fields = definition.get('properties', {})
        labels = [key + (' (required)' if key in required else '') for key in fields]
        note = 'Payload · ' + name + ' ↔ Wire' + name
        if labels:
            note += ' · ' + ', '.join(labels)
        proofs = []
        profile = row.get('profile')
        if profile:
            selected = profile['fields']
            check(profile['owner'] and profile['scope'] and selected
                  and len(selected) == len(set(selected)) and set(selected) <= fields.keys(),
                  'Missing field or disposition for ' + verb)
            proof = profile['proof']
            matches = [n for n, line in enumerate(source(proof['path']), 1)
                       if proof['symbol'] in line and ('fn ' in line or 'test(' in line)]
            check(len(matches) == 1, 'Missing or ambiguous source assertion for ' + verb)
            proofs.append(f"{proof['path']}:{matches[0]}")
            note += '\n' + profile['owner'] + ' · ' + profile['scope']
        output[verb] = note, proofs
    return output


def verify(data):
    chart = read('orchestration/connect.yaml')
    rules = [(r['family'].removeprefix('ORCH-'), r['id'], r['on'], r['proof']) for r in chart['transitions']]
    check(chart['model_version'] == 3 and len(rules) >= 234, 'Expected the full v3 chart')
    same('YAML rows', map(tuple, data['rules']), rules)
    anchors = {match[1]: n for n, line in enumerate(source('orchestration/connect.yaml'), 1)
               if (match := re.fullmatch(r'\s*"id"\s*:\s*"(ORCH-[^"]+/[^"]+)"\s*,?\s*', line))}
    check(data['ruleLines'] == [anchors[rid] for _, rid, _, _ in data['rules']],
          'Missing or stale direct YAML rule links')
    ledger = read('docs/developer/connect-orchestration-state-machine-plan.json')
    requirements = {r['id'] for r in ledger['verification']['requirements']}
    flows = set()
    families = []
    for key, name, groups, req, owner, cost, live, durable, failure in data['tx']:
        check(key not in flows and re.fullmatch('[a-z0-9_-]+', key), f'Duplicate or invalid flow {key}')
        check(all([name, req, owner, live, durable, failure]) and cost in set('AZREP'), f'Incomplete flow {key}')
        check(all(n.isdecimal() and 'CO-R' + n.zfill(3) in requirements for n in req.split(' ')),
              f'Unknown CO-R in {key}')
        flows.add(key)
        families.extend(groups.split())
    same('Family ownership', families, {r[0] for r in rules})

    wire = data['wire']
    fields = wire_fields(wire)
    runpy.run_path(str(ROOT/'scripts/check-contract-fields.py'))['sdk_fields'](data)
    kinds = read('contracts/schemas/uctp-envelope-2.schema.json')['properties']['type']['enum']
    check(len(kinds) == 70, 'Review changes to the 70-message UCTP inventory')
    same('UCTP messages', (w['verb'] for w in wire), kinds)
    ids = {e['type']: e['id'] for e in read('contracts/uctp-gate-6-requirements.json')['envelopes']}
    for item in wire:
        verb = item['verb']
        check(item['id'] == ids.get(verb) and item['flow'] in flows and item['direction'] and item['notes'], verb)
        check((item['sdk'] and (item['service'] or item['server'])) or item['gaps']
              or (item.get('profile', {}).get('owner') != 'Shared SDK' and fields[verb][1]),
              f'Unexplained gap {verb}')
        same(verb, ((r['id'], r['event']) for r in item['chart']),
             ((rid, event) for _, rid, event, _ in rules if event == verb or event.startswith(verb + ':')))
        for field in ('sdk', 'service', 'server', 'browser_sdk', 'related_application', 'chart'):
            for ref in item.get(field, []):
                reference(ref['path'], ref['line'], ref.get('symbol') or ref['id'])

    # Use the registered methods from live Rust source, including both verbs
    # on shared byte routes. Compare placeholder names only via OpenAPI references.
    inventory = runpy.run_path(str(ROOT / 'scripts/check-gate6-http-inventory.py'))['render']()
    pairs = {(o['method'].upper(), r['path']): o['references']
             for r in inventory['routes'] for o in r.get('operations', [])}
    check(len(pairs) == inventory['explicit_http_operations'] == 29, 'Review changed HTTP inventory')
    same('HTTP registrations', ((r['method'], r['path']) for r in data['http']), set(pairs))
    named = read('contracts/openapi-application-http.json')
    commands = named['components']['schemas']['Input_TaskCommand']['oneOf']
    selectors = named['x-connect-dispatch']
    canonical = {v['verb']: v['flow'] for v in wire if v['http']}
    variants = {
        'canonicalCommand': canonical.keys(),
        'executeNamedApplicationOperation': [s['selector'] for s in selectors if s['supported']],
        'mutateRecord': ['redact', 'delete'],
        'protectedTaskAccess': ['issue', 'revoke'],
        'incomingContactCommand': ['list', 'get', 'resolve', 'reject'],
        'telnyxObservation': ['message.received', 'message.finalized'],
    }
    seen = set()
    for route in data['http']:
        key, oid = (route['method'], route['path']), route['operationId']
        refs = pairs[key]
        ref = next((v for v in refs if route['openapi'] == v['document'] + '#' + v['pointer']), None)
        check(ref and read(ref['document'])['paths'][ref['path']][ref['method']]['operationId'] == oid,
              f'OpenAPI {key}')
        check(route['handler'] and route['service'] and (route['client'] or route.get('no_sdk_reason')), str(key))
        choices = route['operations']
        check(choices and oid not in seen, f'Missing or duplicate operation {key}')
        seen.add(oid)
        if oid in variants:
            same(oid, (o['name'] for o in choices), variants[oid])
        else:
            check(len(choices) == 1, f'Unexpected variants for {oid}')
        for operation in choices:
            if oid == 'canonicalCommand':
                check(canonical[operation['name']] == operation['flow'], f'Divergent HTTP flow {operation}')
            for row in [operation, *operation.get('actions', [])]:
                check(row['flow'] in flows and row['implementation'] and row['name'] and row['mode'], str(row))
            if operation['name'] == 'task':
                same('Task actions', (a['name'] for a in operation['actions']),
                     ('task.' + c['properties']['action']['const'] for c in commands))
    check(variants.keys() <= seen, 'Missing multi-operation HTTP endpoint')
    refused = next(u for u in data['unsupported'] if u['path'] == 'POST /v1/operations')
    same('HTTP refused', refused['selectors'], (s['selector'] for s in selectors if not s['supported']))
    for entry in data['extra']:
        check(entry['handler'] and entry['registration'] and (entry['client'] or entry['no_sdk_reason']),
              f'Incomplete alternate ingress {entry["transport"]}')
    for path, line in re.findall(r'((?:crates|sdk|contracts|orchestration)/[\w./-]+)(?::(\d+))?',
                                 json.dumps([data['http'], data['extra']])):
        reference(path, line)
    print(f'Validated {len(flows)} transactions, {len(wire)} UCTP types, {len(pairs)} HTTP pairs, '
          f'{len(rules)} YAML rows and {len(set(families))} families. Structural checks only.')


def main():
    text = PAGE.read_text()
    maps = re.findall(r'<script\b[^>]*\bid="map"[^>]*>(.*?)</script>', text, re.S)
    check(len(maps) == 1, 'Expected a single embedded map')
    for href in re.findall(r'<a\b[^>]* href="([^"]+)"', text.split('<script', 1)[0]):
        path, _, anchor = href.partition('#')
        target = (DOCS / path).resolve() if path else PAGE
        check(target.is_relative_to(ROOT) and target.is_file(), f'Broken link {href}')
        if anchor:
            check(f'id="{anchor}"' in target.read_text(), f'Missing anchor {href}')
    bindings = re.findall(r'<a data-runtime-fn="(\w+)" href="../../(crates/[^"]+\.rs)"', text)
    check(len(bindings) == text.count('data-runtime-fn=') >= 14, 'Missing runtime bindings')
    schema = runpy.run_path(str(ROOT / 'scripts/check-session-runtime-schema.py'))
    retired = '|'.join(sorted(schema['RETIRED'] | schema['VIEWS']))
    for symbol, path in bindings:
        code = '\n'.join(source(path))
        check(re.search(r'\bfn\s+' + re.escape(symbol) + r'\b', code),
              f'Missing runtime binding {path}::{symbol}')
        check(not re.search(rf'\b(?:FROM|JOIN|INTO|UPDATE)\s+(?:main\.)?(?:{retired})\b', code, re.I),
              f'Retired Session SQL in {path}')
    schema['verify']()
    verify(json.loads(maps[0]))
    print(f'Checked {len(bindings)} runtime bindings.')


if __name__ == '__main__':
    main()
