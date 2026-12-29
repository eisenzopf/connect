#!/usr/bin/env python3
"""Check the offline Session transaction map against its sources, without building Rust."""

import argparse
from collections import Counter
from functools import lru_cache
import hashlib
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


# Link each reviewed wire claim to the exact regression identities in both directions.
# Missing evidence stays visible as a gap. A definition or a source reference alone
# cannot promote a profile, including the reserved signed observation family.
WIRE_CHECKS = {
    'conversation.close': ['RTEST-510', 'RTEST-976'],
    'session.invite': ['RTEST-510'],
    'session.accept': ['RTEST-509', 'RTEST-1110', 'RTEST-508'],
    'session.cancel': ['RTEST-509', 'RTEST-1110', 'RTEST-508'],
    'message.read': ['RTEST-511', 'RTEST-976'],
    'message.history': ['RTEST-511', 'RTEST-976'],
    'session.update': ['RTEST-292', 'RTEST-293', 'RTEST-294'],
    'session.reject': ['RTEST-1081', 'RTEST-1077'],
    'session.consult': [
        'RTEST-1085', 'RTEST-1086', 'RTEST-1087', 'RTEST-972', 'RTEST-973',
        'RTEST-1238', 'RTEST-1239',
    ],
    'session.consult.return': ['RTEST-1085', 'RTEST-1087', 'RTEST-1238', 'RTEST-1239'],
    'session.handoff': [
        'RTEST-1086', 'RTEST-1009', 'RTEST-1010', 'RTEST-1011', 'RTEST-1012',
        'RTEST-1013', 'RTEST-1014', 'RTEST-1238', 'RTEST-1239',
    ],
}



# These paths exercise the installed media and authorization boundary, in addition
# to the indexed command/response checks. Both return branches must be observed.
RETURN_MEDIA = {
    'production_public_rust_sdk_consultation_return_retains_actual_private_and_restored_audio',
    'production_public_rust_sdk_consultation_return_after_remote_eof_reports_no_continuing_call',
}
MEDIA_PROOFS = {
    'session.consult': ('gate6_canonical_runtime', RETURN_MEDIA),
    'session.consult.return': ('gate6_canonical_runtime', RETURN_MEDIA),
    'session.handoff': ('orchestration_qualification', {
        'co_r025_native_session_owner_handoff',
        'co_r026_candidate_revocation_refuses_publication',
        'co_r026_candidate_revocation_at_public_completion_refuses_publication',
    }),
}


def check_media(verb, records):
    binary, required = MEDIA_PROOFS[verb]
    module = 'canonical_native_connections::consultation::sdk_controls::' if binary == 'gate6_canonical_runtime' else ''
    for name in required:
        hits = [(case, group) for group in records.values() for case in group['checks']
                if case['binary'] == binary and case['symbol'] == module + name]
        check(len(hits) == 1 and hits[0][0]['result'] == 'Passed',
              f'Missing unique installed media result for {verb} {name}')
        case, group = hits[0]
        check(case['path'] in group['sources'] and group['sources']
              and re.fullmatch(r'[a-f0-9]{64}', group['sha256']), 'Missing media proof inputs')
        for path, sha in group['sources'].items():
            check(hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == sha,
                  'Stale media input ' + path)


# The first Linux run predates the invitation, membership, update and
# consultation guards. Its results cannot qualify those subsequent changes.
PRE_GUARD_REVISION = '21d610dc17464b670dad8f605e3bc09d58db6d75'
# Replace only after an independent review of the exact private Linux run.
WIRE_RECEIPT_SHA256 = 'd4db42077aa4955269e8cb2b3abd3e299c1523a20ee914241ed37d4d7a044413'


def verify_build_reports(receipt, raw):
    # Direct Cargo runs save the compiler output alongside the libtest
    # reports. A renamed binary or a failed build cannot qualify a profile.
    import runtime_wire_receipts as linux
    for name, group in receipt['groups'].items():
        if receipt['mode'] == 'installed' and name == linux.SDK_BINARY:
            continue
        report = json.loads((raw / (name + '.json')).read_bytes(), object_pairs_hook=linux.unique)
        binaries = []
        last = None
        finished = 0
        with (raw / (name + '.cargo')).open() as stream:
            for line in stream:
                last = json.loads(line, object_pairs_hook=linux.unique)
                if last.get('reason') == 'build-finished':
                    finished += 1
                if last.get('executable') and last['profile']['test']:
                    kind = 'test' if '--test' in group['build'] else 'lib'
                    features = ['cli', 'default', 'test-support'] if 'test-support' in group['build'] else []
                    check(last.get('reason') == 'compiler-artifact' and last['target']['name'] == name
                          and last['target']['kind'] == [kind] and sorted(last['features']) == features,
                          'Wrong test target or feature scope for ' + name)
                    binaries.append(last['executable'])
        check(finished == 1 and last.get('reason') == 'build-finished' and last.get('success') is True
              and binaries == [report['binary']], 'Missing exact test artifact for ' + name)


def check_receipts(wire, raw=None, archived_logs=None):
    import runtime_wire_receipts as linux
    from runtime_validation_receipts import references, validate_receipts
    register = read('docs/developer/connect-validation-ids.json')
    manifest = read('docs/developer/connect-runtime-change-review.json')
    refs = references(register)
    outcomes = validate_receipts(manifest, register)
    hashes = manifest['sha256'] | manifest['unchanged_inputs']
    cases = linux.assignments(WIRE_CHECKS, MEDIA_PROOFS, manifest, refs)
    past = linux.RECEIPT.with_name('connect-wire-linux-21d610dc1.json').read_bytes()
    check(hashlib.sha256(past).hexdigest() == '24b3188cf0027ccc180dfc749b2510a75492a600d15899855024b631267b7e10',
          'Historical wire evidence changed')
    old = json.loads(past, object_pairs_hook=linux.unique)
    check(old['source'] == PRE_GUARD_REVISION and old['mode'] == 'installed'
          and all(v == 'Passed' for v in linux.verify(old, cases, archived_logs).values()),
          'Missing historical Linux evidence')
    if archived_logs:
        print('Matched 29 historical Linux passes at 21d610dc1 to their separate reports and logs.')
    public = linux.RECEIPT.read_bytes()
    check(hashlib.sha256(public).hexdigest() == WIRE_RECEIPT_SHA256, 'Unreviewed Linux wire receipt')
    receipt = json.loads(public, object_pairs_hook=linux.unique)
    current = linux.verify(receipt, cases, raw)
    if raw:
        verify_build_reports(receipt, raw)
    methods = read('docs/developer/connect-runtime-contract-audit.json')['methods']
    same('Wire check assignments', (w['verb'] for w in wire if 'checks' in w.get('profile', {})),
         WIRE_CHECKS.keys())
    for row in wire:
        verb, profile = row['verb'], row.get('profile', {})
        if verb == 'session.observation':
            check(row['gaps'] and not profile.get('verification'), 'Missing signed observation proof')
        if verb not in WIRE_CHECKS:
            continue
        method = methods[verb]
        check(method['rust'] in {f"{r['path']}:{r['line']}" for r in row['sdk']},
              'Missing Rust binding for ' + verb)
        for field, languages in [('managed_sdk', ('ts', 'python')), ('browser_sdk', ('browser',))]:
            same(field + ' bindings for ' + verb,
                 (f"{r['path']}:{r['line']}" for r in row[field]), (method[k] for k in languages))
        ids = profile['checks']
        same('Required checks for ' + verb, ids, WIRE_CHECKS[verb])
        proof = profile['proof']
        check((proof['path'], proof['symbol']) in [refs[key] for key in ids], 'Wrong proof for ' + verb)
        check(bool(row['gaps']) != bool(profile.get('verification', '').strip()),
              'Wire evidence must specify either a verified result or an unresolved gap for ' + verb)
        if not row['gaps']:
            if verb in MEDIA_PROOFS:
                # The supplemental ledger is historical. The same media selectors
                # and source checks must now pass on the current Linux owner.
                check_media(verb, receipt['groups'])
            for key in ids:
                path, _ = refs[key]
                check(current[key] == 'Passed', 'Missing Linux case ' + key + ' for ' + verb)
                check(outcomes[key][0] == 'Passed', 'Missing passing case ' + key + ' for ' + verb)
                check(hashlib.sha256((ROOT / path).read_bytes()).hexdigest() == hashes.get(path),
                      'Stale test source for ' + key)
            check(receipt['source'] != PRE_GUARD_REVISION, 'Pre-guard evidence cannot qualify ' + verb)
            check(receipt['source'][:9] in profile['verification'], 'Missing Linux revision for ' + verb)
    if raw:
        print(f"Matched {len(current)} exact wire results to Linux reports and raw logs. "
              f"{sum(v == 'Passed' for v in current.values())} passed.")


def wire_fields(wire):
    """Match the complete registry and HTTP mirror, including nested variants.

    A named source test is a review link. It never grants a behavior pass.
    """
    check_receipts(wire)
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
            if profile.get('verification'):
                note += '\n' + profile['verification']
        output[verb] = note, proofs
    return output


def check_contact(operation):
    """Bind each application variant to its live owner and commit path."""
    name = operation['name']
    store = 'crates/connect-store/src/'
    ledger = store + 'participant_routes/bindings/journal.rs'
    contacts = store + 'contacts.rs'
    if name == 'contact_state':
        expected = [(store + 'conversations.rs', 'if let Operation::ContactState'),
                    (contacts, 'fn state('), (store + 'conversations.rs', '?.finish(view)?'),
                    (contacts, 'fn disclose(')]
    elif name in {'contact_pairing_start', 'contact_pairing_complete', 'contact_pairing_revoke'}:
        variant = 'Operation::ContactPairing' + name.split('_')[-1].title()
        expected = [(store + 'operations/mod.rs', variant), (ledger, 'fn stage_pairing('),
                    (contacts, variant), (contacts, 'fn reduce('),
                    (store + 'artifacts/command.rs', 'fn stage_application('),
                    (store + 'artifacts/command.rs', '.append_application_group('),
                    ('crates/connect-durable/src/movement.rs', 'fn append_application_group('),
                    (ledger, 'fn publish_pairing(')]
    else:
        return
    anchors = re.findall(r'([\w./-]+\.rs):(\d+)', operation['implementation'])
    check([path for path, _ in anchors] == [path for path, _ in expected],
          f'Wrong contact path for {name}')
    for (path, line), (_, symbol) in zip(anchors, expected):
        reference(path, line)
        check(symbol in source(path)[int(line) - 1], f'Stale contact reference for {name}')
    if name != 'contact_state':
        lines = source(anchors[0][0])
        start = int(anchors[0][1]) - 1
        check(any('bindings::stage_pairing(' in line for line in lines[start:start + 12]),
              f'Expected live pairing dispatch for {name}')


def check_contact_ownership(data, chart, audit):
    # ORCH-OPERATION is shared. Its default transaction is cancellation.
    ids = {f"ORCH-OPERATION/contact-{suffix}" for suffix in (
        "start", "verify", "expire", "revoke", *(f"miss-{i}" for i in range(1, 6)))}
    selected = {rule["id"] for rule in chart["transitions"] if "Contact.pairing" in rule["from"]}
    check(selected == ids and data.get("ruleFlows") == dict.fromkeys(ids, "admin"),
          "Each contact transition must select TX-026")
    contract = source("contracts/connect-operations.md")
    lines = []
    for heading in ("**Ownership.**", "**One atomic append.**"):
        found = [n for n, text in enumerate(contract, 1) if text.startswith(heading)]
        check(len(found) == 1, f"Expected one {heading} paragraph in connect-operations.md")
        lines += found
    for key, row in audit["transactions"].items():
        for line in lines:
            check(f"contracts/connect-operations.md:{line}" in row["refs"],
                  "Missing C009-009 journal ownership link for " + key)


def check_transaction_coverage(rows, audit):
    # CO-R038 follows the same Conversation from the initial Message through
    # consultation, transfer, device movement, End and recipient history.
    expected = set("invite reply end offer select replace consult handoff room member message read history".split())
    actual = {row[0] for row in rows if '38' in row[3].split()}
    check(expected <= actual, 'Missing CO-R038 transaction links ' + ', '.join(sorted(expected - actual)))
    for name, line in [('read', 10), ('admin', 7)]:
        ref = f'contracts/contact-pairing-v1.md:{line}'
        check(ref in audit['transactions'][name]['refs'], f'Missing C021-001 link for {name}')


def verify(data):
    check_transaction_coverage(data['tx'], read('docs/developer/connect-runtime-contract-audit.json'))
    chart = read('orchestration/connect.yaml')
    check_contact_ownership(data, chart, read('docs/developer/connect-runtime-contract-audit.json'))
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
        for field in ('sdk', 'service', 'server', 'browser_sdk', 'managed_sdk', 'related_application', 'chart'):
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
            if oid == 'executeNamedApplicationOperation':
                check_contact(operation)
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wire-logs', type=Path, help='Also verify the exact private Linux reports and logs')
    parser.add_argument('--historical-wire-logs', type=Path, help='Also verify original Linux reports at 21d610dc1')
    args = parser.parse_args()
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
    data = json.loads(maps[0])
    verify(data)
    if args.wire_logs or args.historical_wire_logs:
        check_receipts(data['wire'], args.wire_logs, args.historical_wire_logs)
    print(f'Checked {len(bindings)} runtime bindings.')


if __name__ == '__main__':
    main()
