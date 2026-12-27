#!/usr/bin/env python3
"""Render the reference tables from the contract files. The prose around them is written by hand."""
import argparse
import csv
import html
import importlib.util
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / 'docs'
PAGES = {'server-http': ['ROUTES', 'COMMANDS', 'APPLICATION', 'PROBLEMS'],
    'sdk': ['METHODS', 'EVENTS', 'STATES', 'KINDS'],
    'protocol': ['ENVELOPES', 'LEDGER']}
# The physical peer that carries the media has to send these. HTTP answers 501.
PEER_ONLY = {'connection.update', 'connection.end', 'stream.subscribe', 'stream.unsubscribe', 'dtmf.send'}
FAMILY_DOCUMENTS = ['context', 'membership', 'messages', 'attachments', 'operations', 'events',
    'conversations', 'routing']

spec = importlib.util.spec_from_file_location('navigation', ROOT / 'scripts/generate-developer-navigation.py')
navigation = importlib.util.module_from_spec(spec)
spec.loader.exec_module(navigation)


def load(path):
    return json.loads((ROOT / path).read_text())


def code(value):
    return f'<code>{html.escape(str(value))}</code>'


def table(caption, heads, rows):
    head = ''.join(f'<th scope="col">{html.escape(x)}</th>' for x in heads)
    body = '\n'.join(f'<tr><th scope="row">{row[0]}</th>' + ''.join(f'<td>{x}</td>' for x in row[1:]) + '</tr>' for row in rows)
    # Wide tables scroll inside their own focusable region on a small screen.
    return (f'<div class="dev-table" role="region" tabindex="0" aria-label="{html.escape(caption)}"><table><caption>'
        f'{html.escape(caption)}</caption><thead><tr>{head}</tr></thead><tbody>\n{body}\n</tbody></table></div>')


def codes(values):
    return ', '.join(code(x) for x in values) or 'None'


def required(schema, name):
    fields = schema['$defs'].get(name, {}).get('required', [])
    return codes(fields)


def payload_names(schema):
    """Envelope type to payload definition and required scope fields, from the schema's own conditions."""
    found = {}
    for rule in schema['allOf']:
        kind = rule.get('if', {}).get('properties', {}).get('type', {}).get('const')
        payload = rule.get('then', {}).get('properties', {}).get('payload', {})
        if kind and '$ref' in payload:
            # A later rule for the same type covers one variant of its payload.
            found.setdefault(kind, (payload['$ref'].rsplit('/', 1)[1], rule['then'].get('required', [])))
    return found


def http_commands():
    """Command and permission of every finite control, from the table the server itself uses."""
    source = (ROOT / 'crates/connect-mcp/src/canonical_tools.rs').read_text()
    rows = re.findall(r'\(\s*"connect_[a-z_]+",\s*"([a-z.]+)",\s*"([a-z._]+)",\s*(true|false),?\s*\)', source)
    assert len(rows) >= 20 and len({x[0] for x in rows}) == len(rows), 'The command table moved'
    return {command: (permission, read == 'true') for command, permission, read in rows}


def routes():
    inventory, about = load('contracts/http-endpoints.json'), load('docs/reference/http-routes.json')['routes']
    rows, seen = [], set()
    for route in inventory['routes']:
        for item in route.get('operations', []):
            reference = item['references'][0]
            operation = load(reference['document'])['paths'][reference['path']][item['method']]
            name = operation['operationId']
            assert name in about, f'No description for {name}'
            seen.add(name)
            auth = [next(iter(x)) for x in operation.get('security', []) if x]
            auth = {'bearerAuth': 'Bearer', 'operatorBearer': 'Administrator bearer', 'telnyxSignature': 'Telnyx signature'}[auth[0]] if auth else 'None'
            if name == 'claimEnrollment':
                auth = 'Signed claim'
            rows.append([f'{code(item["method"].upper())} {code(route["path"])}', html.escape(about[name]['about']),
                html.escape(about[name]['surface'].capitalize()), auth, ', '.join(sorted(operation['responses'])),
                f'<a href="../../{reference["document"]}">{html.escape(Path(reference["document"]).stem)}</a>'])
    assert seen == set(about), f'Unknown descriptions {sorted(set(about) - seen)}'
    return table('Every HTTP route', ['Route', 'Use', 'HTTPS surface', 'Authentication', 'Statuses', 'Schema'], rows)


def commands(schema):
    names, controls, rows = payload_names(schema), http_commands(), []
    for command, (permission, read) in controls.items():
        payload, scope = names[command]
        scope = scope + ([] if read else ['operation_id'])
        rows.append([code(command), code(permission), 'No, 501' if command in PEER_ONLY else 'Yes', codes(scope), required(schema, payload)])
    assert PEER_ONLY <= set(controls)
    return table('Commands and their permissions', ['Command', 'Permission', 'Over HTTP', 'Required envelope fields', 'Required payload fields'], rows)


def application():
    document = load('contracts/openapi-application-http.json')
    named = [x['$ref'].rsplit('Request_', 1)[1] for x in document['components']['schemas']['ApplicationOperation']['oneOf']]
    owners = {}
    for family in FAMILY_DOCUMENTS:
        for selector in load(f'contracts/openapi-{family}.json')['paths']['/v1/operations']['post'].get('x-connect-supported-selectors', []):
            owners.setdefault(selector.split('.')[0], family)
    rows = []
    for name in dict.fromkeys(named):
        family = owners.get(name)
        link = f'<a href="../../contracts/openapi-{family}.json">openapi-{family}</a>' if family else '<a href="../../contracts/openapi-application-http.json">openapi-application-http</a>'
        rows.append([code(name), link])
    return table('Named application operations', ['Value of op', 'Schema and policy notes'], rows)


def problems():
    rows = [[code(f'{x["category"]}/{x["reason"]}'), str(x['code']), html.escape(x['kind']), {'refused': 'Refused. Nothing happened.', 'uncertain': 'Uncertain. Read the original operation first.'}[x['keyed']]]
        for x in sorted(load('contracts/fixtures/problem-status-kinds.json')['rows'], key=lambda x: (x['code'], x['category'], x['reason']))]
    return table('Problems and what they mean for a change', ['Problem', 'Status', 'SDK error kind', 'If you sent a change'], rows)


def declared(reference):
    path, line = reference.rsplit(':', 1)
    text = (ROOT / path).read_text().splitlines()[int(line) - 1]
    match = re.search(r'(?:fn |def )([a-z_]+)', text) or re.match(r'\s*(?:async )?([A-Za-z]+)\s*[:(]', text)
    assert match, f'No method on {reference}'
    return match[1]


def methods():
    contract = load('contracts/sdk-gate-6-api.json')['methods']
    with (DOCS / 'developer/connect-contract-master.csv').open(newline='') as stream:
        located = {row['id'].removeprefix('SDK/'): row['refs'].split(' | ') for row in csv.DictReader(stream) if row['kind'] == 'SDK method'}
    assert {x['id'] for x in contract} == set(located)
    rows = []
    for item in contract:
        names = {}
        for reference in located[item['id']]:
            language = 'rust' if reference.startswith('crates/') else 'python' if reference.startswith('sdk/python') else 'browser' if 'browser' in reference else 'node'
            names[language] = declared(reference)
        assert set(names) == {'rust', 'node', 'browser', 'python'}, item['id']
        assert names['node'] == names['browser'] == item['target_typescript'].rsplit('.', 1)[1], item['id']
        rows.append([code(item['target_typescript']), code(names['rust']), code(names['python']), code(item['canonical_type']), code(item['await_result']),
            'Yes' if item['logical_operation_id_required'] else 'No'])
    return table('Shared SDK methods', ['TypeScript (Node and browser)', 'Rust', 'Python', 'Command', 'Awaiting returns', 'Needs a saved operation ID'], rows)


def events():
    rows = []
    for entry in load('contracts/openapi-events.json')['components']['schemas']['JournalData']['oneOf']:
        data = entry['properties'].get('data', {})
        name = data.get('$ref', '').rsplit('/', 1)[-1].removeprefix('Msg_') or 'Inline object'
        rows.append([code(entry['properties']['kind']['const']), html.escape(name)])
    return table('Event kinds', ['Kind', 'Data schema in openapi-events'], rows)


def states():
    vectors = load('contracts/uctp-vectors/operation-transitions.json')
    rows = [[code(x), 'Yes' if x in vectors['terminal'] else 'No', codes(vectors['edges'][x])] for x in vectors['states']]
    return table('Operation states', ['State', 'Final', 'Can become'], rows)


def kinds():
    found = {}
    for row in load('contracts/fixtures/problem-status-kinds.json')['rows']:
        found.setdefault(row['kind'], []).append(f'{row["code"]} {row["category"]}/{row["reason"]}')
    return table('SDK error kinds that come from a server problem', ['Kind', 'Problems'], [[code(k), '<br>'.join(html.escape(x) for x in sorted(v))] for k, v in sorted(found.items())])


def envelopes(schema):
    names, controls = payload_names(schema), http_commands()
    baseline = {x['type']: x['id'] for x in load('contracts/uctp-gate-6-requirements.json')['envelopes']}
    rows = [[code(kind), 'Yes' if kind in controls and kind not in PEER_ONLY else 'No', required(schema, names[kind][0]) if kind in names else 'See the contract', baseline.get(kind, 'Added by connect/2')]
        for kind in schema['properties']['type']['enum']]
    return table('Envelope types of connect/2', ['Type', 'Accepted over HTTP', 'Required payload fields', 'Baseline ID'], rows)


def ledger():
    source = load('contracts/uctp-gate-6-requirements.json')
    sections = {}
    for item in source['requirements']:
        sections.setdefault(item['section'], []).append(item)
    parts = []
    for section, items in sections.items():
        rows = [[code(x['id']), html.escape(x['classification'].replace('-', ' ')), html.escape(x['applicability'].replace('-', ' ')),
            f'{x["source_lines"][0]} to {x["source_lines"][1]}', html.escape(x['owner_component'].replace('-', ' ')), html.escape(x['runtime_status'].replace('-', ' '))] for x in items]
        heading = items[0]['heading']
        parts.append(f'<details><summary>{html.escape(heading)} ({len(items)})</summary>' +
            table(f'Clauses of {heading}', ['Clause', 'Kind', 'Applies', 'Source lines', 'Owner', 'Conformance run'], rows) + '</details>')
    run = sum(x['runtime_status'] != 'not-run' for x in source['requirements'])
    summary = f'<p>{len(source["requirements"])} clauses in {len(sections)} sections. The ledger records a conformance run for {run} of them.</p>'
    return summary + '\n' + '\n'.join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='Report drift without writing')
    args = parser.parse_args()
    schema = load('contracts/schemas/uctp-envelope-2.schema.json')
    blocks = {'ROUTES': routes(), 'COMMANDS': commands(schema), 'APPLICATION': application(), 'PROBLEMS': problems(),
        'METHODS': methods(), 'EVENTS': events(), 'STATES': states(), 'KINDS': kinds(),
        'ENVELOPES': envelopes(schema), 'LEDGER': ledger()}
    links = load('docs/navigation.json')['routes']
    changed = []
    for name, wanted in PAGES.items():
        page = DOCS / 'reference' / f'{name}.html'
        source = page.read_text()
        items = '\n'.join(f'<li><a href="{html.escape(navigation.relative(page, x["href"]))}">{html.escape(x["label"])}</a></li>' for x in links)
        output = navigation.block(source, 'NAV', f'<nav class="dev-nav" aria-label="Developer documentation"><div class="dev-shell"><ul>\n{items}\n</ul></div></nav>')
        for block in wanted:
            output = navigation.block(output, block, blocks[block])
        for link in re.findall(r'\bhref="([^"]+)"', output):
            path, _, fragment = html.unescape(link).partition('#')
            if '://' in path:
                continue
            target = (page.parent / path).resolve() if path else page
            assert target.is_relative_to(ROOT) and target.is_file(), (page.name, link)
            text = output if target == page else target.read_text() if fragment else ''
            assert not fragment or target.suffix != '.html' or f'id="{fragment}"' in text, (page.name, link)
        if output != source:
            changed.append(page.name)
            if not args.check:
                page.write_text(output)
    print(json.dumps({'check': args.check, 'pages': len(PAGES), 'changed': changed, 'scope': 'Agreement of the tables with the contract files and local links. No server or SDK runs.'}))
    if args.check and changed:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
