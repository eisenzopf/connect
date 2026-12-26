"""Field and variant bindings for the non-UCTP portion of the master register."""
from collections import defaultdict
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
SPEC = 'contracts/sdk-gate-6-api.json'
SDK = 'crates/connect-client/src/sdk/'
TS = 'sdk/typescript/src/'
PY = 'sdk/python/connect_sdk/'
CHECKER = 'scripts/check-contract-fields.py'


def require(ok, message):
    if not ok:
        raise ValueError(message)


def read(path):
    return json.loads((ROOT / path).read_text())


@lru_cache(None)
def lines(path):
    require(not Path(path).is_absolute() and '..' not in Path(path).parts, path)
    return (ROOT / path).read_text().splitlines()


@lru_cache(None)
def unique(path, needle, *, declaration=False):
    matches = [i for i, line in enumerate(lines(path), 1)
               if (line.startswith(needle) if declaration else needle in line)]
    require(len(matches) == 1, 'Missing or ambiguous field reference ' + path + ' ' + needle)
    return f'{path}:{matches[0]}'


def camel(name):
    return re.sub('_([a-z])', lambda match: match[1].upper(), name)


def declarations(path, start):
    number = int(unique(path, start).split(':')[1])
    result = {}
    required = ('    #[serde(deserialize_with = "required_nullable")]',)
    annotations = {
        'intent': required,
        'ended_reason': required,
        'capabilities_offer': (
            '    #[cfg_attr(',
            '        feature = "schema",',
            '        schemars(with = "Option<std::collections::BTreeMap<String, Value>>")',
            '    )]',
            '    #[serde(deserialize_with = "required_offer")]',
        ),
    } if start == 'pub struct SessionView {' else {}
    preceding = []
    for n, line in enumerate(lines(path)[number:], number + 1):
        if line == '}' or not line.strip():
            require(not preceding, f'Unexpected trailing annotation {path}:{n}')
            break
        match = re.fullmatch(r'    (?:pub |readonly )?(\w+): (.+?)[;,]?', line)
        if annotations and not match:
            preceding.append(line)
            continue
        require(match and match[1] not in result, f'Unrecognized SDK field {path}:{n}')
        require(tuple(preceding) == annotations.get(match[1], ()),
                f'Unexpected SDK field decoder or nullability {path}:{n}')
        preceding.clear()
        result[match[1]] = (f'{path}:{n}', match[2])
    return result


def row(key, title, source, refs, methods, flows, note, status='Scope'):
    return dict(id=key, kind='Contract field', title=title, source=source,
                methods=list(dict.fromkeys(methods)), flows=list(dict.fromkeys(flows)), status=status,
                note=note, refs=list(dict.fromkeys(refs)))


def sdk_fields(data):
    spec = read(SPEC)
    profiles = data['nonwire']
    require(set(profiles) == {'session_snapshot','saved_reference','session_codec_reconciliation'},
            'Incomplete SDK field profiles')
    verbs = {m['canonical_type']:m['id'] for m in spec['methods']}
    groups = {verbs[w['verb']]:w['flow'] for w in data['wire'] if w['verb'] in verbs}
    mutations = [v['id'] for v in spec['methods'] if v['logical_operation_id_required']]
    result = {}
    commands = {k:w for w in data['wire'] if (k:=verbs.get(w['verb']))}
    superseded = read('orchestration/superseded-v2-rows.json')
    historic = set(superseded['history_only']) | {v['id'] for v in superseded['rows']}
    required_proofs = {
        'session_snapshot': {SDK+'sessions.rs','sdk/tests/test_python_sessions.py',
                             'sdk/tests/node_sessions.test.mjs','sdk/tests/browser_sdk.test.mjs'},
        'saved_reference': {SDK+'operation.rs','sdk/tests/test_python_movements.py','sdk/tests/check_continuations.mjs'},
        'session_codec_reconciliation': {SDK+'codec_reconciliation.rs','sdk/tests/test_python_sessions.py',
                                         'sdk/tests/node_sessions.test.mjs','sdk/tests/browser_sdk.test.mjs'},
    }
    def add(group, key, path, refs, methods, note):
        test = profiles[group]['assertions']
        require(len(test)==len(required_proofs[group]) and {p for p,_ in test}==required_proofs[group],
                'Missing SDK counterexample '+group)
        references = refs + [unique(p, symbol) for p, symbol in test]
        # Local saved scopes do not execute a chart. Only a continuation
        # specific to a particular command can identify its owning dispatch.
        selected = set()
        if group == 'session_snapshot' or '/commands/' in path:
            for method in methods:
                binding = commands[method]
                references.extend(f"{site['path']}:{site['line']}" for site in binding['service'])
                selected.update(rule['id'] for rule in binding['chart'] if rule['id'] not in historic)
            note += (' Command selectors · '+', '.join(sorted(selected))+'.' if selected else
                     ' Read projection. No state transition is selected.')
        elif group == 'saved_reference':
            references.append(unique(SDK+'operation.rs','pub fn reference_json(&self)'))
            note += ' This is local serialization. No YAML transition is executed.'
        name = 'Field/SDK/' + group + '/' + key
        require(name not in result, 'Duplicate field ' + name)
        result[name] = row(name, group+' · '+key, SPEC+'#/'+group+'/'+path, references,
                           methods, sorted({groups[m] for m in methods}), note)
    group = 'session_snapshot'
    fields = spec[group]['fields']
    require(fields == profiles[group]['fields'] and len(set(fields))==len(fields), 'SDK Session field inventory changed')
    for document, schema in [('application-http', 'Output_SessionView'), ('events', 'SessionSnapshot')]:
        snapshot = read(f'contracts/openapi-{document}.json')['components']['schemas'][schema]
        require(set(snapshot['required']) == set(fields) == snapshot['properties'].keys(),
                'Divergent required Session snapshot fields in ' + document)
        offer = snapshot['properties']['capabilities_offer']
        choices = offer.get('type') if isinstance(offer, dict) else None
        if isinstance(offer, dict) and 'anyOf' in offer:
            choices = [branch.get('type') for branch in offer['anyOf']]
        require(isinstance(choices, list) and sorted(choices) == ['null', 'object'],
                'Session capabilities must be object or null in ' + document)
    bindings = [
        ('crates/connect-protocol/src/session_control.rs','pub struct SessionView {',False),
        (SDK+'sessions.rs','pub struct SessionSnapshot {',False),
        (PY+'sdk_types.py','class SessionSnapshot:',False),
        (TS+'node_sessions.ts','export interface SdkSessionSnapshot {',True),
        (TS+'browser_sdk.ts','export interface BrowserSessionSnapshot {',True),
        (TS+'events.ts','export interface SessionSnapshot {',False),
    ]
    declarations_by_field = defaultdict(list)
    for path, title, managed in bindings:
        body = declarations(path,title)
        expected = {(camel(k) if managed else k):k for k in fields}
        require(body.keys()==expected.keys(), 'Divergent Session shape '+path)
        for name,(ref,shape) in body.items():
            declarations_by_field[expected[name]].append((ref,shape))
    helper = SDK+'helper/session.rs'
    start=int(unique(helper,'fn snapshot_json(value: SessionSnapshot)').split(':')[1])
    end=next(n for n,line in enumerate(lines(helper)[start:],start+1) if line=='}')
    encoded={}
    for i in range(start, end):
        for name, value in re.findall(r'"(\w+)"\s*:\s*value\.(\w+)',lines(helper)[i-1]):
            require(name==camel(value) and value not in encoded, 'Crossed Session projection '+name)
            encoded[value]=f'{helper}:{i}'
    require(set(encoded)==set(fields), 'Incomplete Session projection in Rust SDK helper')
    for n, key in enumerate(fields):
        decl = declarations_by_field[key]
        refs = [ref for ref,_ in decl] + [
            encoded[key],
            unique(SDK+'sessions.rs','impl TryFrom<SessionView> for SessionSnapshot'),
            unique(PY+'sdk_sessions.py','def _snapshot('), unique(TS+'node_sessions.ts','export function sessionSnapshot('),
            unique(TS+'browser_sdk.ts','function sessionView('),unique(TS+'event_session.ts','export function sessionSnapshot(')]
        note = ('SessionView → Rust → Python → Node → browser → event decoder. '+key+' ↔ '+camel(key)
                +'. Types in declaration order · '+' / '.join(shape for _,shape in decl)
                +'. The valid projection and each field with an incompatible type share a test per consumer.')
        add(group,key,'fields/'+str(n),refs,['conversation.snapshot'],note)

    group = 'saved_reference'
    parsed = [unique(SDK+'operation.rs','SavedReference::deserialize(&value)'),
              unique(PY+'client.py','value["schema"] != "connect-operation-reference/1"'),
              unique(TS+'node_sdk.ts','copy.schema !== "connect-operation-reference/1"'),
              unique(TS+'browser_sdk.ts','saved.schema !== "connect-operation-reference/1"')]
    for prop in ('fields','scope_fields'):
        require(spec[group][prop]==profiles[group][prop], 'Changed reference shape '+prop)
        for n, key in enumerate(spec[group][prop]):
            add(group,key,prop+'/'+str(n),parsed,mutations,
                'Local restoration under the saved descriptor. Round trip the allowed scopes and reject a wrong type before IO.')
    examples = {m['command']:m['continuation'] for m in read('sdk/tests/saved_continuations.json')}
    contexts = spec[group]['continuation']['commands']
    require(examples.keys()==contexts.keys(), 'Uncovered continuation variant')
    for command, shape in contexts.items():
        sample = examples[command]
        require(sample['kind']==shape['kind'] and set(shape['required'])<=sample.keys()
                and set(sample)<=set(shape['required']+shape['optional']), 'Continuation fixture mismatch '+command)
        for prop in ('required','optional'):
            for n,key in enumerate(shape[prop]):
                add(group,command+'/'+key,f'continuation/commands/{command}/{prop}/{n}',parsed,[verbs[command]],
                    shape['kind']+' · '+prop+'. Mutation tests omit the field and cross command descriptors.')
    group = 'session_codec_reconciliation'
    required = spec[group]['continuation']['required']
    example = read('sdk/tests/codec_reconciliation.json')['saved']['continuation']
    require(profiles[group]['fields']==required and set(required)==set(example), 'Uncovered codec continuation')
    # Only the policy and its successful publication create a work reference.
    # Status and cancellation consume that reference without issuing a policy.
    service = 'crates/connect-service/src/'
    aggregate = service+'canonical_session_codecs/aggregate'
    projection = service+'session_runtime/membership_journal/projection/'
    sdk = SDK+'codec_reconciliation.rs'
    fields = {'kind':'"codec-reconciliation"', 'record_id':'issued.record_id',
              'policy_operation_id':'key.operation_id', 'policy_revision':'revision'}
    require(set(required)==fields.keys(), 'Unreviewed codec continuation producer')
    selectors = ('ORCH-SESSION-UPDATE/renegotiate','ORCH-SESSION-UPDATE/applied')
    active = {r['id']:r for r in read('orchestration/connect.yaml')['transitions'] if r['id'] not in historic}
    require([active[r]['on'] for r in selectors]==['session.update:renegotiate','session.update.applied']
            and 'journal.recordSessionUpdate' in active[selectors[1]]['emit'], 'Wrong codec policy selectors')
    refs = [
        unique(aggregate+'/coordinator.rs','pub(crate) fn reserve_codec_jobs('),
        unique(aggregate+'.rs','record_id: record_id(&self.tenant.to_string(), &self.owner, &operation_id)'),
        unique(projection+'prepare.rs','codec: a.codec.as_ref().map(|p| p.reference())'),
        unique(projection+'receipts.rs','codec_reconciliation: self.codec.clone()'),
        unique(aggregate+'.rs','pub(crate) fn record(&self) -> Result<OperationRecord>'),
        unique(aggregate+'/journal.rs','pub(crate) async fn cancel('),
        unique(sdk,'pub(super) fn reference('),
    ]
    for n,key in enumerate(required):
        producer = unique(sdk,'"'+key+'":'+fields[key]+',')
        add(group,key,'continuation/required/'+str(n),parsed+refs+[producer],
            ['session.update','operation.status','operation.cancel'],
            'A completed policy with live targets supplies the original work reference. '
            'The SDK encodes '+key+' from '+fields[key]+'. Restoring the handle is local. '
            'Observation and cancellation retain the original policy scope. Policy selectors · '+', '.join(selectors)+'.')
    return result


def token(key):
    return str(key).replace('~','~0').replace('/','~1')


def schema_entries(node, path=''):
    """Report individual field presence and each declared choice, even for unregistered schemas."""
    if isinstance(node,list):
        for n, child in enumerate(node):
            yield from schema_entries(child,path+'/'+str(n))
    elif isinstance(node,dict):
        properties=node.get('properties')
        if isinstance(properties,dict):
            mandatory=node.get('required',[])
            for field, shape in properties.items():
                yield path+'/properties/'+token(field),field,('required' if isinstance(mandatory,list) and field in mandatory else 'optional'),shape
        for kind in ('oneOf','allOf','anyOf','enum'):
            options=node.get(kind)
            if isinstance(options,list):
                for n,shape in enumerate(options):
                    yield path+'/'+kind+'/'+str(n),kind+' '+str(n),'variant',shape
        for key,child in node.items():
            if key not in ('example','examples','default','description'):
                yield from schema_entries(child,path+'/'+token(key))


def shape_name(shape):
    encoded=json.dumps(shape,sort_keys=True,ensure_ascii=False,separators=(',',':'))
    digest=hashlib.sha256(encoded.encode()).hexdigest()[:16]
    if isinstance(shape,dict):
        selected={key:shape[key] for key in ('type','$ref','const','enum','format','items','required','additionalProperties',
            'minimum','maximum','minLength','maxLength','pattern','minItems','maxItems','oneOf','allOf','anyOf') if key in shape}
        encoded=json.dumps(selected,ensure_ascii=False,separators=(',',':'))
    return (encoded[:200]+'…' if len(encoded)>200 else encoded)+' · shape '+digest


def references(node):
    if isinstance(node,dict):
        if isinstance(node.get('$ref'),str):
            yield node['$ref']
        for child in node.values():
            yield from references(child)
    elif isinstance(node,list):
        for child in node:
            yield from references(child)


def detached_shapes(file, obj):
    """Independently compare the profiles mirrored at transport boundaries."""
    definitions=obj['$defs']
    profiles={
        'enrollment-1.schema.json': ('','scripts/generate-enrollment-openapi.py'),
        'native-activation-cut-1.schema.json': ('NativeActivation','scripts/generate-canonical-http-openapi.py'),
        'replacement-decoder-readiness-1.schema.json': ('ReplacementReadiness','scripts/generate-canonical-http-openapi.py'),
        'webrtc-public-video-1.schema.json': ('WireWebRtcPublicVideo','scripts/generate-gate6-schemas.py'),
        'webrtc-public-video-bridge-1.schema.json': ('WireWebRtcPublicVideoBridge','scripts/generate-gate6-schemas.py'),
    }
    prefix,owner=profiles[file.name]
    api='contracts/openapi-'+('canonical-http' if prefix else 'enrollment')+'.json'
    mirror=read(api)['components']['schemas']
    def convert(node):
        if isinstance(node,dict):
            return {key:convert(value) for key,value in node.items()}
        if isinstance(node,list):
            return [convert(value) for value in node]
        if isinstance(node,str) and node.startswith('#/$defs/'):
            return '#/components/schemas/'+prefix+node[8:]
        return node
    expected=convert(definitions)
    if not prefix:
        for key in ('offer_response','credential_response','revoke_response'):
            target=obj['properties'][key]['$ref'].rsplit('/',1)[-1]
            expected[target]['properties']['profile']={'const':'connect-enrollment/1'}
        expected['EnrollmentOffer']['properties']['profile']={'const':'connect-enrollment/1'}
    for key,value in expected.items():
        canonical={k:v for k,v in mirror[prefix+key].items() if not k.startswith('x-')}
        require(canonical=={k:v for k,v in value.items() if not k.startswith('x-')},
                'Divergent detached profile '+file.name+' '+key)
    return [unique(owner,file.name),unique(CHECKER,'def detached_shapes(',declaration=True)]


def pointer(obj, path):
    for part in path[1:].split('/'):
        name = part.replace('~1', '/').replace('~0', '~')
        obj = obj[int(name) if isinstance(obj, list) else name]
    return obj


def directions(obj):
    """Trace the actual OpenAPI request and response roots independently."""
    result = defaultdict(set)
    for url, path in obj.get('paths', {}).items():
        for method, operation in path.items():
            if method not in ('delete', 'get', 'head', 'options', 'patch', 'post', 'put', 'trace'):
                continue
            for part, direction in (('parameters', 'request'), ('requestBody', 'request'),
                                    ('responses', 'response')):
                if part not in operation:
                    continue
                root = '/paths/' + token(url) + '/' + method + '/' + part
                result[root].add(direction)
                frontier = list(references(operation[part]))
                while frontier:
                    ref = frontier.pop()
                    require(ref.startswith('#/components/'), 'Non-local OpenAPI reference ' + ref)
                    if direction in result[ref[1:]]:
                        continue
                    result[ref[1:]].add(direction)
                    frontier.extend(references(pointer(obj, ref[1:])))
    return result


def application_shapes(obj):
    """Compare all declared variants, including the unsupported complement."""
    from copy import deepcopy
    schemas = obj['components']['schemas']
    for path, sides in directions(obj).items():
        title = path.rsplit('/', 1)[-1]
        require(not (title.startswith(('Input_', 'Request_')) and 'response' in sides
                     or title.startswith('Output_') and 'request' in sides),
                'Crossed application direction ' + path)
    catalog = read('contracts/application-http-dispatch.json')
    def variants(name, discriminator):
        choices = schemas[name]['oneOf']
        result = {v['properties'][discriminator]['const']: v for v in choices}
        require(len(result) == len(choices), 'Duplicate variant in ' + name)
        return result

    def selector(sample):
        if sample['op'] == 'membership':
            return 'membership.' + sample['request']['change']['action']
        if sample['op'] == 'message_receipt':
            return 'message_receipt.' + sample['state']
        return sample['op']

    dispatch = obj['x-connect-dispatch']
    cases = {selector(v['sample']): v['response_kind'] for v in catalog['cases']}
    require(len(cases) == len(catalog['cases']) == len(dispatch)
            and cases == {v['selector']: v['response_kind'] for v in dispatch}
            and all(v['supported'] is (v['response_kind'] is not None) for v in dispatch),
            'Application dispatch and response selectors disagree')
    actions = variants('Input_TaskCommand', 'action')
    require(len(actions) == len(catalog['task_cases'])
            and {v['sample']['request']['command']['action']: v['response_kind']
                 for v in catalog['task_cases']} == dict.fromkeys(actions, cases['task']),
            'Task command and response selectors disagree')
    requests = variants('Input_Operation', 'op')
    require(requests.keys() == {s.split('.')[0] for s in cases}
            and schemas['WireOperation'] == schemas['Input_Operation'],
            'Wire and serde operation shapes disagree')
    public = {k[8:]: v for k, v in schemas.items() if k.startswith('Request_')}
    roots = schemas['ApplicationOperation']['oneOf']
    require(len(public) == len(roots)
            and all(ref == {'$ref': '#/components/schemas/Request_' + k}
                    for ref, k in zip(sorted(roots, key=lambda r: r['$ref']), sorted(public))),
            'Named application request references disagree')
    members = variants('Input_MembershipAction', 'action')
    states = schemas['Input_ClientReceiptState']['enum']
    require({'membership.' + k for k in members} == {s for s in cases if s.startswith('membership.')}
            and len(states) == len(set(states))
            and {'message_receipt.' + k for k in states} == {s for s in cases if s.startswith('message_receipt.')},
            'Unsupported membership or receipt selector lost')
    for live, copies in ((True, public), (False, variants('RetiredTopLevelOperation', 'op'))):
        names = {k for k, v in cases.items() if (v is not None) == live}
        require(copies.keys() == {s.split('.')[0] for s in names}, 'Wrong application request partition')
        for tag, actual in copies.items():
            expected = deepcopy(requests[tag])
            props = expected['properties']
            if tag == 'membership':
                require(props['request'] == {'$ref': '#/components/schemas/Input_MembershipRequest'},
                        'Wrong membership request reference')
                req = deepcopy(schemas['Input_MembershipRequest'])
                require(req['properties']['change'] == {'$ref': '#/components/schemas/Input_MembershipAction'},
                        'Wrong membership action reference')
                req['properties']['change'] = dict(schemas['Input_MembershipAction'],
                    oneOf=[v for k, v in members.items() if 'membership.' + k in names])
                props['request'] = req
            elif tag == 'message_receipt':
                require(props['state'] == {'$ref': '#/components/schemas/Input_ClientReceiptState'},
                        'Wrong receipt state reference')
                props['state'] = dict(schemas['Input_ClientReceiptState'],
                    enum=[v for v in states if 'message_receipt.' + v in names])
            require(actual == expected, 'Named or retired request differs from serde ' + tag)
    outcomes = variants('Output_Outcome', 'kind')
    published = variants('ApplicationOutcome', 'kind')
    require(published == {kind: outcomes[kind] for kind in set(cases.values()) if kind is not None},
            'Response variants differ from dispatch or serde')
    require(schemas['ApplicationResponse'] == schemas['Output_Response'],
            'Application response wrapper differs from serde')
    op = obj['paths']['/v1/operations']['post']
    for media, name in ((op['requestBody'], 'ApplicationOperation'),
                        (op['responses']['200'], 'ApplicationResponse')):
        require(media['content']['application/json']['schema'] == {'$ref': '#/components/schemas/' + name},
                'Wrong application envelope ' + name)


def sample_paths(obj):
    """Record concrete input occurrences. Do not guess ambiguous union branches."""
    catalog = read('contracts/application-http-dispatch.json')
    seen = defaultdict(set)
    def visit(schema, path, sample, wire):
        if not isinstance(schema, dict):
            return
        if '$ref' in schema:
            target = schema['$ref'][1:]
            visit(pointer(obj, target), target, sample, wire)
        if isinstance(sample, dict):
            for key, shape in schema.get('properties', {}).items():
                if key in sample:
                    child = path + '/properties/' + token(key)
                    pointer_path=wire+'/'+token(key)
                    seen[child].add((index,pointer_path))
                    visit(shape, child, sample[key],pointer_path)
            for i, shape in enumerate(schema.get('oneOf', [])):
                tags = {k: v['const'] for k, v in shape.get('properties', {}).items()
                        if isinstance(v, dict) and 'const' in v}
                if tags and all(k in sample and sample[k] == v for k, v in tags.items()):
                    child = path + '/oneOf/' + str(i)
                    seen[child].add((index,wire))
                    visit(shape, child, sample,wire)
        if isinstance(sample, list) and 'items' in schema:
            for position,value in enumerate(sample):
                visit(schema['items'], path + '/items', value,wire+'/'+str(position))
        for i, option in enumerate(schema.get('enum', [])):
            if type(option) is type(sample) and option == sample:
                seen[path + '/enum/' + str(i)].add((index,wire))
    for index,row in enumerate(catalog['cases'] + catalog['task_cases']):
        for root in ('WireOperation', 'Input_Operation', 'ApplicationOperation' if row['response_kind']
                     else 'RetiredTopLevelOperation'):
            path = '/components/schemas/' + root
            schema = pointer(obj, path)
            if root == 'ApplicationOperation':
                path = '/components/schemas/Request_' + row['sample']['op']
                schema = pointer(obj, path)
            visit(schema, path, row['sample'],'')
    return seen


def schema_fields(data):
    """Trace only real registered paths. Shared historical DTOs have no implicit SDK route."""
    all_rows={}
    files=sorted((ROOT/'contracts').glob('openapi-*.json'))+sorted((ROOT/'contracts/schemas').glob('*.json'))
    structural=[unique(CHECKER,'def schema_entries(',declaration=True),
                unique(CHECKER,'def directions(',declaration=True),
                unique(CHECKER,'def probe_shape(',declaration=True),
                unique('scripts/check-contract-master.py','def negative_checks(',declaration=True)]
    codec='crates/connect-protocol/examples/application_http_schema.rs'
    samples=[unique(codec,'serde_json::from_slice::<Operation>(&bytes)'),
             unique('scripts/check-application-http-schema.py','def reject_mutated_field('),
             unique('scripts/check-application-http-schema.py',"assert result['decoded'] and result['response_kind']")]
    ids={m['canonical_type']:m['id'] for m in read(SPEC)['methods']}
    for file in files:
        if file.name=='uctp-envelope-2.schema.json':
            continue
        name=str(file.relative_to(ROOT))
        obj=read(name)
        detached=detached_shapes(file,obj) if file.parent.name=='schemas' else []
        owners=defaultdict(list)
        named=file.name=='openapi-application-http.json'
        usage = directions(obj)
        witnessed = set()
        roles={item['selector']:item['response_kind'] for item in obj.get('x-connect-dispatch',[]) if item['supported']} if named else {}
        components=obj.get('components',{})
        for route in data['http']:
            if not route['openapi'].startswith(name+'#/'):
                continue
            path=route['openapi'].split('#')[1]
            operation=obj['paths'][next(k for k in obj['paths'] if '/paths/'+token(k)+'/'+route['method'].lower()==path)][route['method'].lower()]
            frontier=list(references(operation))
            owners[path].append(route)
            seen=set()
            while frontier:
                ref=frontier.pop()
                if ref in seen or not ref.startswith('#/components/'):
                    continue
                seen.add(ref)
                value=obj
                for part in ref[2:].split('/'):
                    value=value[part.replace('~1','/').replace('~0','~')]
                owners[ref[1:]].append(route)
                frontier.extend(references(value))

        # The named request copies are generated from exact serde variants.
        # Follow their references separately to avoid inheriting unrelated
        # operation implementations through a shared application endpoint.
        selected=defaultdict(set)
        if named:
            application_shapes(obj)
            witnessed = sample_paths(obj)
            schemas=components['schemas']
            def trace(variant, selectors):
                frontier=list(references(variant))
                seen=set()
                while frontier:
                    ref=frontier.pop()
                    if ref in seen or not ref.startswith('#/components/schemas/'):
                        continue
                    seen.add(ref)
                    selected[ref[1:]].update(selectors)
                    frontier.extend(references(schemas[ref.rsplit('/',1)[-1]]))

            for i,variant in enumerate(schemas['Input_Operation']['oneOf']):
                tag=variant['properties']['op']['const']
                selectors={s for s in roles if s.split('.')[0]==tag}
                if not selectors:
                    continue
                key='Request_'+tag
                public=schemas[key]
                base='/components/schemas/'+key
                selected['/components/schemas/Input_Operation/oneOf/'+str(i)].update(selectors)
                selected['/components/schemas/WireOperation/oneOf/'+str(i)].update(selectors)
                if tag=='membership':
                    changes=public['properties']['request']['properties']['change']['oneOf']
                    selected['/components/schemas/Input_MembershipRequest'].update(selectors)
                    for n, action in enumerate(schemas['Input_MembershipAction']['oneOf']):
                        selector=tag+'.'+action['properties']['action']['const']
                        if selector in selectors:
                            selected['/components/schemas/Input_MembershipAction/oneOf/'+str(n)].add(selector)
                    actual=set()
                    for n,change in enumerate(changes):
                        selector=tag+'.'+change['properties']['action']['const']
                        actual.add(selector)
                        selected[base+'/properties/request/properties/change/oneOf/'+str(n)].add(selector)
                        trace(change,{selector})
                    require(actual==selectors, 'Wrong top-level membership actions')
                elif tag=='message_receipt':
                    states=public['properties']['state']['enum']
                    require({tag+'.'+state for state in states}==selectors,'Wrong receipt states')
                    for n,state in enumerate(schemas['Input_ClientReceiptState']['enum']):
                        if tag+'.'+state in selectors:
                            selected['/components/schemas/Input_ClientReceiptState/enum/'+str(n)].add(tag+'.'+state)
                else:
                    require(public==variant,'Named request diverges from serde '+tag)
                    trace(public,selectors)
                selected[base].update(selectors)
            for n,variant in enumerate(schemas['Input_TaskCommand']['oneOf']):
                action='task.'+variant['properties']['action']['const']
                selected['/components/schemas/Input_TaskCommand/oneOf/'+str(n)].add(action)
            advertised={v['properties']['kind']['const']:v for v in schemas['ApplicationOutcome']['oneOf']}
            require(set(advertised)==set(roles.values()),'Wrong advertised outcome kinds')
            for group in ('Output_Outcome','ApplicationOutcome'):
                for i,variant in enumerate(schemas[group]['oneOf']):
                    kind=variant['properties']['kind']['const']
                    if kind not in advertised:
                        continue
                    require(variant==advertised[kind],'Changed application result '+kind)
                    names={k for k,v in roles.items() if v==kind}
                    selected[f'/components/schemas/{group}/oneOf/{i}'].update(names)
                    trace(variant,names)

        for path,label,presence,shape in schema_entries(obj):
            if file.name=='openapi-canonical-http.json' and (path.startswith('/components/schemas/Wire')
                    or path.startswith('/components/schemas/Envelope/')):
                continue
            if '/examples/' in path or '/example/' in path:
                continue
            key='Field/'+file.stem+path
            prefixes=[path[:i] for i,c in enumerate(path) if c=='/']+[path]
            routes=next((owners[p] for p in reversed(prefixes) if p in owners),[])
            selectors=next((selected[p] for p in reversed(prefixes) if p in selected),None)
            if selectors is not None:
                routes=[v for v in data['http'] if v['operationId']=='executeNamedApplicationOperation']
            refs=structural+detached
            if named:
                refs.append(unique(CHECKER,'def application_shapes(',declaration=True))
            if path in witnessed:
                refs.extend(samples)
            flows=[]
            methods=[]
            evidence=[]
            for route in routes:
                refs.extend(re.findall(r'[\w./-]+\.(?:rs|ts|py):\d+', ' '.join(str(route.get(k) or '') for k in ('registration','handler','service','client'))))
                candidates=[o for outer in route['operations'] for o in (outer,*outer.get('actions',[]))
                            if selectors is None or o['name'] in selectors]
                if len(route['operations'])==1 or selectors is not None:
                    for op in candidates:
                        flows.append(op['flow'])
                        if op['name'] in ids:
                            methods.append(ids[op['name']])
                        refs.extend(re.findall(r'[\w./-]+\.(?:rs|ts|py):\d+',str(op.get('implementation',''))+' '+str(op.get('sdk',''))))
                        evidence.append(op['name'])
                else:
                    evidence.append(route['operationId'])
            roles_here = next((usage[p] for p in reversed(prefixes) if p in usage), set())
            direction = ' and '.join(sorted(roles_here)) or 'no live OpenAPI direction'
            note=presence+' · '+direction+' · '+shape_name(shape)+'. '
            note+=('Route or selector · '+', '.join(evidence)+'. ' if evidence else 'No specific live selector assigned. ')
            if path in witnessed:
                cases=sorted(witnessed[path])
                note+='Input witnesses · '+', '.join(f'dispatch-{index}{pointer}' for index,pointer in cases)+'. '
                note+='Each witness identifies its concrete JSON path in the codec report. '
            if 'response' in roles_here and named:
                refs.append(unique(codec,'serde_json::from_slice::<Response>(&bytes)'))
            if presence != 'variant' and (shape is True or shape == {} or shape == {'default': None}):
                note+='Unconstrained JSON value. '
            note+=('Shape and concrete input binding. Live service evidence is tracked separately.'
                   if path in witnessed else 'Schema structure only.')
            require(key not in all_rows,'Duplicate schema field '+key)
            all_rows[key]=row(key,label,name+'#'+path,refs,methods,flows,note,'Scope' if evidence else 'Boundary')
    return all_rows


PROBLEMS = 'contracts/fixtures/problem-status-kinds.json'


def problem_fields(data, vectors=None):
    """Bind each public status, category and reason to both SDK certainty cases."""
    import ast
    protocol = 'crates/connect-protocol/src/canonical_http.rs'
    source = (ROOT / protocol).read_text()
    table = re.search(r'pub const PROBLEMS: [^=]*= &(\[.*?\n\]);', source, re.S)
    require(table, 'Missing canonical public problem table')
    entries = ast.literal_eval(re.sub(r'//[^\n]*', '', table[1]))
    require(len(entries) == len({name for name, *_ in entries}), 'Duplicate server problem name')
    public = defaultdict(list)
    for name, code, category, reason in entries:
        public[code, category, reason].append(name)
    schema = read('contracts/openapi-canonical-http.json')['components']['schemas']['Problem']
    require(set(schema['required']) == set(schema['properties']) == {'code', 'category', 'reason'}
            and schema['additionalProperties'] is False, 'Changed public problem shape')
    for n, field in enumerate(('code', 'category')):
        values = schema['properties'][field]['enum']
        require(set(values) == {key[n] for key in public} and len(values) == len(set(values)),
                'OpenAPI disagrees with public problem ' + field)
    methods = {m['canonical_type']:m['id'] for m in read(SPEC)['methods']}
    flows = sorted({w['flow'] for w in data['wire'] if w['verb'] in methods})
    refs = [unique(path, needle) for path, needle in (
        ('contracts/connect-uctp.md', 'fixtures/problem-status-kinds.json'),
        (protocol, 'pub const PROBLEMS:'),
        (protocol, 'pub fn from_error('),
        (protocol, 'pub fn server_code('),
        ('crates/connect-client/src/sdk.rs', 'fn problem_error('),
        (SDK+'administration.rs', 'fn application_error('),
        (TS+'canonical_validation.ts', 'export function problemKind('),
        (TS+'canonical_validation.ts', 'export function problemUncertain('),
        (TS+'canonical_validation.ts', 'export function refused('),
        (TS+'browser_sdk.ts', 'problemKind(error.problem)'),
        (PY+'_sdk_http_protocol.py', 'def _refused('),
        ('crates/connect-client/src/sdk.rs', 'fn problem_statuses_map_to_the_shared_kind_and_certainty_table('),
        ('sdk/tests/canonical_http.test.mjs', 'problem-status-kinds.json'),
        ('sdk/tests/browser_sdk_raw.test.mjs', 'problem-status-kinds.json'),
        ('sdk/tests/test_python_http.py', 'problem-status-kinds.json'),
    )]
    result = {}
    expected_kind = {400:'validation', 413:'validation', 401:'authentication', 403:'authentication',
                     409:'conflict', 488:'unsupported', 501:'unsupported', 504:'deadline'}
    special = {'resync_required':'resync-required', 'operation_gone':'receipt-unavailable'}
    for index, v in enumerate(read(PROBLEMS)['rows'] if vectors is None else vectors):
        require(set(v) == {'code','category','reason','kind','keyed','unkeyed'}
                and type(v['code']) is int, 'Malformed SDK problem vector')
        code, category, reason = key = (v['code'], v['category'], v['reason'])
        require(key in public, 'Undeclared public problem ' + str(key))
        kind = special.get(reason, expected_kind.get(code, 'application'))
        uncertain = (code >= 500 and code != 501) or reason == 'reconciliation_required'
        certainty = 'uncertain' if uncertain else 'refused'
        require((v['kind'],v['keyed'],v['unkeyed']) == (kind,certainty,'read-only'),
                'Crossed public problem kind or certainty ' + reason)
        name = f'Field/SDK/problem/{code}/{category}/{reason}'
        require(name not in result, 'Duplicate public problem ' + name)
        result[name] = row(name, f'{code} {category}/{reason}', f'{PROBLEMS}#/rows/{index}',
                           refs, methods.values(), flows,
                           f'SDK kind {kind}. Keyed mutations are {certainty}. Unkeyed reads are read-only. '
                           'Server codes include ' + ', '.join(public[key]) + '.')
    require(len(result) == len(public), 'Incomplete public problem fixtures')
    return result


def problem_counterchecks(data):
    rows = read(PROBLEMS)['rows']
    problem_fields(data, rows)
    rejected = 0
    for altered in (rows[:-1], rows + rows[:1],
                    [dict(rows[0], kind='application'), *rows[1:]],
                    [dict(rows[0], unkeyed='uncertain'), *rows[1:]],
                    [dict(v, keyed='refused') if v['reason']=='reconciliation_required' else v for v in rows]):
        try:
            problem_fields(data, altered)
        except ValueError:
            rejected += 1
            continue
        raise ValueError('Accepted an incomplete or crossed SDK problem vector')
    return dict(public_tuples=len(rows), rejected_mutations=rejected)


def fields(data):
    return {**sdk_fields(data),**schema_fields(data),**problem_fields(data)}


@lru_cache(None)
def reply_example():
    vectors = read('contracts/uctp-vectors/gate6-envelope.json')['vectors']
    return next(v['envelope'] for v in vectors if v['valid'] and v['id'] == 'schema-handoff.received')


def string_example(node):
    uid = '11111111-1111-4111-8111-111111111111'
    digest = 'a' * 64
    choices = ('a' * min(node.get('minLength', 1), 1024), '0', 'ev1_a', uid, 'a' * 32, digest,
               'obs_' + digest, 'a.' + digest, '/v1/conversations/a/artifacts/b/links/c.' + digest,
               'https://example.invalid', 'wss://example.invalid', 'sip:example.invalid',
               'ctg1.' + uid + '.' + digest)
    return next((text for text in choices if re.search(node.get('pattern', ''), text)), '')


def probe_shape(validator, document, path, presence, shape):
    """Check one declaration in isolation. A local value need not form a whole request."""
    if '/enum/' in path and path.rsplit('/', 2)[-2] == 'enum':
        parent = pointer(document, path.rsplit('/', 2)[0])
        check = validator.evolve(schema=parent)
        require(check.is_valid(shape), 'Unusable enum choice ' + path)
        require(not check.is_valid({'unexpected': True}), 'Open enum ' + path)
        return True, True
    if presence != 'variant':
        parent_path, name = path.rsplit('/properties/', 1)
        parent = pointer(document, parent_path) if parent_path else document
        name = name.replace('~1', '/').replace('~0', '~')
        # Check the enclosing declaration, independent of the child's type.
        required = parent.get('required', [])
        require(len(required) == len(set(required)) and set(required) <= parent['properties'].keys()
                and (name in required) == (presence == 'required'),
                'Invalid property presence ' + path)
        missing = [e for e in validator.evolve(schema=parent).iter_errors({})
                   if e.validator == 'required' and e.schema is parent]
        require(len(missing) == len(required), 'Missing-property check disagrees ' + path)

    def candidate(node, depth=0):
        if not isinstance(node, dict) or depth > 18:
            return None
        if '$ref' in node:
            if node['$ref'] == '#/components/schemas/Envelope':
                return reply_example()
            return candidate(pointer(document, node['$ref'][1:]), depth+1)
        if 'const' in node:
            return node['const']
        if 'enum' in node:
            return node['enum'][0]
        kind = node.get('type')
        if isinstance(kind, list):
            kind = kind[0]
        if kind == 'null':
            return None
        if 'allOf' in node and node['allOf'][0].get('type') == 'string':
            return candidate(node['allOf'][0], depth+1)
        if kind == 'object' or 'properties' in node or 'allOf' in node:
            props = node.get('properties', {})
            value = {k: candidate(props[k], depth+1) for k in node.get('required', []) if k in props}
            clauses = list(node.get('allOf', []))
            clauses.extend(node[key][0] for key in ('oneOf', 'anyOf') if key in node)
            for part in clauses:
                if '$ref' in part:
                    value.update(candidate(part, depth+1))
                    continue
                if 'if' in part:
                    match = validator.evolve(schema=part['if']).is_valid(value)
                    part = part.get('then' if match else 'else', {})
                for k, extra in part.get('properties', {}).items():
                    if k in value or k in part.get('required', []):
                        value[k] = candidate({**props.get(k, {}), **extra}, depth+1)
            return value
        for key in ('oneOf', 'anyOf'):
            if key in node:
                return candidate(node[key][0], depth+1)
        if kind == 'array':
            return [candidate(node.get('items'), depth+1)] * min(node.get('minItems', 0), 32)
        if kind == 'string':
            return string_example(node)
        if kind in ('integer', 'number'):
            return node.get('minimum', 0)
        if kind == 'boolean':
            return False
        return None

    check = validator.evolve(schema=shape)
    passed = failed = False
    values = [candidate(shape), None, False, 0, -1, 0.5, '', 'wrong', [], [False], {}, {'unexpected': 1}]
    if isinstance(shape, dict):
        if 'not' in shape:
            values.append(candidate(shape['not']))
        condition = {k: candidate(v) for k, v in shape.get('if', {}).get('properties', {}).items()}
        values.append(condition)
        for key in shape.get('then', shape).get('properties', {}):
            values.extend({**condition, key: invalid} for invalid in (None, [], False, '', ['unknown']))
    for value in values:
        if check.is_valid(value):
            passed = True
        else:
            failed = True
        if passed and failed:
            break
    return passed, failed


def counterchecks():
    """Run with the same jsonschema environment as check-application-http-schema.py."""
    from collections import Counter
    from copy import deepcopy
    from jsonschema import Draft202012Validator
    matrix = json.loads(re.search(r'<script type="application/json" id="map">(.*?)</script>',
                         (ROOT/'docs/developer/session-runtime-transactions.html').read_text(), re.S)[1])
    problems = problem_counterchecks(matrix)
    inventory = schema_fields(matrix)
    results = defaultdict(Counter)
    for file in sorted((ROOT/'contracts').glob('openapi-*.json')) + sorted((ROOT/'contracts/schemas').glob('*.json')):
        if file.name == 'uctp-envelope-2.schema.json':
            continue
        obj = read(file)
        require(all(r.startswith('#/') for r in references(obj)), 'Non-local schema reference ' + str(file))
        validator = Draft202012Validator(obj)
        usage = directions(obj)
        seen = sample_paths(obj) if file.name == 'openapi-application-http.json' else set()
        for path, _, presence, shape in schema_entries(obj):
            if 'Field/' + file.stem + path not in inventory:
                continue
            side = next((usage[path[:n]] for n in range(len(path), 0, -1)
                         if path[n:n+1] in ('', '/') and path[:n] in usage), set())
            bucket = results['+'.join(sorted(side)) or 'no live OpenAPI direction']
            ok, bad = probe_shape(validator, obj, path, presence, shape)
            open_value = shape is True or shape == {} or shape == {'default': None}
            require(ok, 'No accepted local value for ' + file.name + '#' + path)
            require(bad or open_value, 'No rejected local value for ' + file.name + '#' + path)
            bucket['declared'] += 1
            bucket['open_value'] += open_value
            bucket['positive'] += ok
            bucket['negative'] += bad
            bucket['both'] += ok and bad
            bucket['without_dispatch_sample'] += path not in seen
            bucket['both_without_dispatch_sample'] += ok and bad and path not in seen
    require(sum(v['declared'] for v in results.values()) == len(inventory), 'Unprobed field or variant')
    app = read('contracts/openapi-application-http.json')
    validator = Draft202012Validator(app)
    catalog = read('contracts/application-http-dispatch.json')
    cases = catalog['cases'] + catalog['task_cases']
    for i, row in enumerate(cases):
        public = row['response_kind'] is not None
        for name, expected in (('WireOperation', True), ('ApplicationOperation', public),
                               ('RetiredTopLevelOperation', not public)):
            schema = app['components']['schemas'][name]
            require(validator.evolve(schema=schema).is_valid(row['sample']) == expected,
                    'Dispatch sample ' + str(i) + ' disagrees with ' + name)
    crossed = deepcopy(app)
    crossed['components']['schemas']['Output_ObservationPage']['properties']['wrong_direction'] = {
        '$ref': '#/components/schemas/Input_TaskCommand'
    }
    try:
        application_shapes(crossed)
    except ValueError as e:
        require('Crossed application direction' in str(e), 'Unrelated direction failure')
    else:
        raise ValueError('Undetected reference from a response to a request')
    for schema, path in (
        ('Request_membership', '/properties/request/properties/change/oneOf/0/required'),
        ('Request_message_receipt', '/properties/message_id/type'),
        ('RetiredTopLevelOperation', '/oneOf/0/required'),
        ('WireOperation', '/oneOf/0/required'),
        ('ApplicationOutcome', '/oneOf/0/properties/data/$ref'),
        ('ApplicationResponse', '/properties/result/oneOf/0/properties/Ok/$ref'),
    ):
        changed = deepcopy(app)
        node = changed['components']['schemas'][schema]
        parent, prop = path.rsplit('/', 1)
        del pointer(node, parent)[prop]
        try:
            application_shapes(changed)
        except ValueError:
            continue
        raise ValueError('Undetected field removal ' + schema + path)
    print(json.dumps(dict(scope='Structural schema probes only, without transport or codec execution',
                          dispatch_samples=len(cases), rejected_mutations=7, sdk_problems=problems, results=results), indent=2))


if __name__ == '__main__':
    counterchecks()
