#!/usr/bin/env python3
"""Generate and validate the Connect contract, SDK, function and storage cross-reference."""
import argparse
from collections import Counter, defaultdict
import csv
from functools import lru_cache
import hashlib
import io
import json
from pathlib import Path
import re
import runpy
import subprocess

ROOT = Path(__file__).resolve().parents[1]
DOC = ROOT / 'docs/developer'
BASE = DOC / 'connect-contract-master'
CLIENT = 'crates/connect-client/src/'
SDK = CLIENT + 'sdk/'
STORE = 'crates/connect-store/src/'
SERVICE = 'crates/connect-service/src/'
DURABLE = 'crates/connect-durable/src/'
FROZEN = 'contracts/sdk-gate-6-api.json'
SUPERSEDED = 'orchestration/superseded-v2-rows.json'
# Verify the exact declarations added in SDK revision 6.
REVISION_SIX = {'conversation.close':'Conversation.close',
                  'message.history':'Conversation.history',
                  'message.read':'Conversation.report_read'}


def retired_rules():
    exclusions=read(SUPERSEDED)
    return {r['id'] for r in exclusions['rows']} | set(exclusions['history_only'])


def require(ok, message):
    if not ok:
        raise ValueError(message)


def digest(p):
    return hashlib.sha256((ROOT/p).read_bytes()).hexdigest()


def read(p):
    return json.loads((ROOT/p).read_text())


@lru_cache(None)
def lines(path):
    require(not Path(path).is_absolute() and '..' not in Path(path).parts, path)
    return (ROOT/path).read_text().splitlines()


def location(ref):
    path, _, n = ref.partition(':')
    source = lines(path)
    require(n.isdecimal() and 1 <= int(n) <= len(source), f'Missing reference {ref}')
    return source[int(n)-1].strip()


def pointer(name):
    return str(name).replace('~','~0').replace('/','~1')


def preview(value):
    if isinstance(value, str):
        return value
    return json.dumps(value,ensure_ascii=False,separators=(',',':'))


def rust_methods():
    """Public declarations on the SDK handles, without using rg as a call graph."""
    result = {}
    for path in [ROOT/(SDK[:-1]+'.rs'), *sorted((ROOT/SDK).glob('*.rs'))]:
        if path.name in ('helper.rs','worker.rs','media.rs','native_negotiation.rs'):
            continue
        owner = None
        for n,line in enumerate(path.read_text().splitlines(),1):
            m = re.match(r'^impl(?:<[^>]+>)?\s+(\w+)',line)
            if m:
                owner=m[1]
            if line.startswith('}'):
                owner=None
            f=re.match(r'^    pub (?:async )?(?:const )?fn (\w+)',line)
            if f and owner:
                key=owner+'.'+f[1]
                require(key not in result, f'Duplicate SDK candidate {key}')
                result[key]=f'{path.relative_to(ROOT)}:{n}'
    content=(ROOT/(SDK+'ids.rs')).read_text()
    for macro,method,number in [('ids','as_str',9),('revisions','get',44)]:
        for ty in re.search(macro+r'!\(([^)]+)\)',content)[1].split(','):
            if ty.strip():
                result[ty.strip()+'.'+method]=SDK+'ids.rs:'+str(number)
    return result


def declarations():
    # Declaration-only language targets. Properties acting as Python protocol
    # methods are included. Nominal data types are inventoried separately.
    for language,ext in [('rust','rs'),('python','py'),('typescript','ts')]:
        path=f'contracts/sdk-api/{language}/contract.{ext}'
        owner=group=''
        for n,line in enumerate(lines(path),1):
            m=re.match(r'^(?:pub |export (?:declare )?)?(?:class|interface|trait|enum|type|struct)\s+(\w+)',line)
            if m:
                owner=m[1]
                group=''
                yield language,owner,'',f'{path}:{n}'
            if not owner:
                continue
            if ext=='ts':
                member=re.match(r'^    readonly (\w+): \{$',line)
                if member:
                    group=member[1]
                if line.startswith('    }'):
                    group=''
                match=re.match(r'^    (?:    )?(\w+)(?:<[^>]*>)?\(',line)
            elif ext=='py':
                match=re.match(r'^    (?:async )?def (\w+)',line)
            else:
                match=re.match(r'^    fn (\w+)',line)
            if owner=='OperationKinds' and ext in ('rs','ts'):
                match=re.match(r'^    (?:pub|readonly) (\w+): OperationKind<',line)
            if match and match[1] not in ('clone','_result_type'):
                name=match[1]
                if group and line.startswith('        '):
                    name=group+'.'+name
                yield language,owner,name,f'{path}:{n}'
            if line.startswith('}'):
                owner=''


def normalize(owner,name):
    name=re.sub('([a-z])([A-Z])',r'\1_\2',name).lower()
    if '.' in name:
        collection,name=name.split('.')
        owner=collection.title()
    collection={'Participants':('Conversation','participant'),'Sessions':('Conversation','session'),
                'Conversations':('Client','conversation'),'Connections':('Session','connection'),
                'Streams':('Connection','stream')}
    if owner in collection:
        owner,noun=collection[owner]
        name={'by_id':noun+'_by_id','create':'create_conversation','add':'add_participant',
              'offer':'offer_connection'}.get(name,name)
    owner={'ConsultationOperation':'Operation','ParticipantClient':'Client','Operations':'Client'}.get(owner,owner)
    name={'__aiter__':'next','value':'to_json','__aexit__':'close'}.get(name,name)
    return owner+'.'+name


def supplemental():
    return {
       'Conversation.receipts':('receipt',[(SDK+'application_reads.rs:158','OwnedReads::receipts'),
           (SERVICE+'lib.rs:1696','Service::execute'),(STORE+'operations/reads.rs:17','Operation::MessageReceipts'),
           (STORE+'recipient_receipts.rs:48','recipient_receipts::page')]),
       'AdministrativeClient.provision':('identity',[(CLIENT+'application/administration.rs:15','provision_with_cancel'),
           (SERVICE+'provisioning.rs:7','Service::execute_provisioning'),(STORE+'provisioning.rs:194','execute_provisioning_with_authority')]),
       'RawCanonical.request':('transport',[(SDK+'raw.rs:88','raw::intent'),(SDK+'worker.rs:756','request')]),
       'Client.incoming_invitations':('notice',[(SDK+'invitations.rs:160','frame'),(SDK+'invitations.rs:319','InvitationStream::next')]),
       'InvitationStream.next':('notice',[(SDK+'invitations.rs:262','receive')]),
       'Client.close':('transport',[(SDK+'worker.rs:850','close')]),
       'Stream.send_rtp':('notice',[(SDK+'worker.rs:590','send_media')]),
       'Stream.send_clock':('notice',[(SDK+'worker.rs:590','send_media')]),
       'Stream.request_keyframe':('notice',[(SDK+'worker.rs:610','request_keyframe')]),
       'Stream.receive_video_feedback':('notice',[(SDK+'worker.rs:628','receive_video_feedback')]),
       'Stream.receive_packet':('notice',[(SDK+'worker.rs:564','receive_media')]),
    }


# The aggregate is created atomically with a live codec policy, never by an
# SDK request. Its handle may observe or cancel, but cannot issue a policy.
AGGREGATE_METHODS=['session.update','operation.status','operation.cancel']
AGGREGATE_BINDINGS={
    'sdk/python/connect_sdk/sdk_sessions.py:123':'def codec_reconciliation(',
    'sdk/typescript/src/node_sessions.ts:210':'codecReconciliation(',
    'sdk/typescript/src/browser_sdk.ts:3677':'codecReconciliation(',
    SDK+'operation.rs:182':'session_codec_reconcile:',
    'sdk/python/connect_sdk/client.py:379':'session_codec_reconcile:',
    'sdk/typescript/src/node_sdk.ts:864':'session_codec_reconcile:',
    'sdk/typescript/src/browser_sdk.ts:871':'session_codec_reconcile:',
    SERVICE+'canonical_session_codecs/aggregate.rs:383':'fn record(',
    SERVICE+'canonical_session_codecs/aggregate/journal.rs:402':'fn cancel(',
}


def sdk_scope(key, direct):
    if key in direct:
        return direct[key],'Declared command'
    if key=='Session.answer_consultation':
        return 'connection.offer','Scoped answer to a pending audio consultation. Completion means muted preparation, not a switch.'
    if key=='Session.invite_participants':
        return 'session.invite','Existing-session variant with topology revision and nonempty targets'
    if key in ('Operation.wait','Operation.wait_until_ready'):
        return 'operation.status','Register the observer, check current status, then wait for a change, a reconnect, cancellation or the deadline. Local cancellation does not cancel the operation. A failed or cancelled terminal observation carries the original operation and recorded reason.'
    if key.endswith('.refresh') and key.split('.')[0] in ('Stream','Participant','Connection','Session'):
        return 'conversation.snapshot','Reads a nested object from a scoped snapshot'
    if key=='EventStream.next':
        return 'events','Consumes the subscription'
    return None,''


@lru_cache(None)
def contract_paths():
    return frozenset(subprocess.check_output(['git','ls-files','contracts'],cwd=ROOT,text=True).splitlines())


@lru_cache(None)
def contract_fields():
    data=json.loads(re.search(r'<script type="application/json" id="map">(.*?)</script>',
                              (DOC/'session-runtime-transactions.html').read_text(),re.S)[1])
    return runpy.run_path(str(ROOT/'scripts/check-contract-fields.py'))['fields'](data)


def graph():
    audit=read(DOC/'connect-runtime-contract-audit.json')
    routes=read(DOC/'connect-sdk-routes.json')
    master=read(FROZEN)
    previous=read(DOC/'connect-orchestration-contract-audit.json')
    ledger=read(DOC/'connect-orchestration-state-machine-plan.json')
    mapping=json.loads(re.search(r'<script type="application/json" id="map">(.*?)</script>',
                        (DOC/'session-runtime-transactions.html').read_text(),re.S)[1])
    transactions=runpy.run_path(str(ROOT/'scripts/check-session-runtime-transactions.py'))
    transactions['verify'](mapping)
    wire_fields=transactions['wire_fields'](mapping['wire'])
    chart=read('orchestration/connect.yaml')
    tx=audit['transactions']
    methods={m['id']:m for m in master['methods']}
    exact_ids=set(methods)
    require(len(methods)==len(master['methods'])==28 and set(routes)==exact_ids==set(audit['methods']),
            'Missing or extra frozen SDK route')
    wires={w['verb']:w for w in mapping['wire']}
    by_wire={v['canonical_type']:k for k,v in methods.items()}
    require(len(by_wire)==len(methods) and by_wire.keys()<=wires.keys(),'Non-unique or missing canonical command')
    by_flow=defaultdict(list)
    family={f:key for key,_,groups,*_ in mapping['tx'] for f in groups.split()}
    for key,row in methods.items():
        by_flow[wires[row['canonical_type']]['flow']].append(key)
    inventory={r['path']:r for r in previous['artifacts']}
    files=sorted(contract_paths())
    inventory['contracts/sdk-api/rust/participant_surface.rs']={
        'kind':'SDK contract test', 'target_owner':'Shared and native Rust SDK consumers, ALIGN-045'}
    inventory['contracts/fixtures/problem-status-kinds.json']={
        'kind':'SDK problem and certainty vectors',
        'target_owner':'Canonical HTTP problems and the Rust, Node, browser and Python SDKs'}
    # PR 21: the attested release of a telephone call or SIP leg, with its refused form.
    for name in ('call_release','sip_release'):
        for folder in ('','negative/'):
            inventory[f'contracts/fixtures/{folder}{name}.json']={
                'kind':'example-or-negative-fixture', 'target_owner':'Proof.fixture'}
    require(set(files)==inventory.keys(),'Review new or retired contract files')
    rows={}
    pinned=set(files)|{SUPERSEDED, 'docs/developer/connect-wire-linux-receipt.json'}
    retired=retired_rules()
    reviewed_flows=runpy.run_path(str(ROOT/'scripts/check-yaml-review-links.py'))['check'](retired)
    signatures=rust_methods()
    direct={}
    def add(key,kind,title,source,methods=(),flows=(),status='Scope',note='',refs=()):
        require(key not in rows,'Duplicate ID '+key)
        links=list(dict.fromkeys(methods))
        targets=list(dict.fromkeys(flows))
        require(set(links)<=exact_ids and set(targets)<=tx.keys(), 'Dangling endpoint in '+key)
        require(status in ('Source','Scope','Local','Boundary','Open','Conflict','Partial','Qualified, load owed'),key)
        refs=list(dict.fromkeys(refs))
        for ref in refs:
            location(ref)
            pinned.add(ref.split(':')[0])
        path=source.split('#')[0].split(':')[0]
        require((ROOT/path).is_file(),source)
        if ':' in source.split('#')[0]:
            location(source.split('#')[0])
        pinned.add(path)
        rows[key]=dict(id=key,kind=kind,title=title,source=source,methods=links,flows=targets,
                       status=status,note=note,refs=refs)
    def related(flows):
        return sorted({k for flow in flows for k in by_flow[flow]})
    def wire_links(verb):
        if verb not in wires:
            return [],[]
        return ([by_wire[verb]] if verb in by_wire else []),[wires[verb]['flow']]
    def evidence(refs):
        return [f"{i['path']}:{i['line']}" for i in refs]

    for n,m in enumerate(master['methods']):
        key=m['id']
        binding=audit['methods'][key]
        route=routes[key]
        flow=wires[m['canonical_type']]['flow']
        public=[binding[k] for k in ('rust','ts','browser','python')]
        candidates=[name for name,source in signatures.items() if source==binding['rust']]
        require(len(candidates)==1, f'Unresolved Rust handle {key} {candidates}')
        direct[candidates[0]]=key
        for source in public:
            location(source)
        require(set(x['layer'] for x in route['chain']) & {'runtime','durable','store'},key+' has no owner')
        require(any(x['layer']=='service' for x in route['chain']),key+' has no service')
        require(route['gap'] and all(x['fn'] and x['note'] for x in route['chain']), key+' lacks edge detail')
        src=FROZEN+'#/methods/'+str(n)
        add('SDK/'+key,'SDK method',m['target_typescript']+' → '+m['canonical_type'],src,[key],[flow],
            'Source',' '.join(dict.fromkeys([binding['assessment'],route['gap']])),public)
        rows['SDK/'+key].update(target=m['target_typescript'],wire=m['canonical_type'],
                                await_result=m['await_result'],logical_id=m['logical_operation_id_required'])
        bridge=[route['managed']]
        if key=='session.invite':
            bridge.append(SDK+'helper/session.rs:169')
        if key=='events':
            bridge.extend([SDK+'helper/managed.rs:137',SDK+'helper/managed.rs:157'])
        add('Bridge/'+key,'Managed wrapper',key,route['managed'],[key],[flow],'Source',
            'Default Node and Python route through sdk-stdio. Browser uses its own peer. See separate runtime boundaries.',bridge)
        for i,x in enumerate(route['chain'],1):
            add(f'{key}/{i:02d}','Call · '+x['layer'],x['fn'],x['ref'],[key],[flow],
                'Source',x['note'],[x['ref'], *x.get('branch_refs', [])])
    for label,refs in [
        ('Node managed',['sdk/typescript/src/node_sdk.ts:1003','sdk/typescript/src/sdk_helper.ts:130']),
        ('Python managed',['sdk/python/connect_sdk/client.py:711','sdk/python/connect_sdk/_sdk_helper.py:181']),
        ('Managed IPC',['crates/connect-server/src/cli/sdk_stdio.rs:165',SDK+'helper/managed.rs:82',SDK+'helper/managed.rs:350',SDK+'helper.rs:319']),
        ('Browser peer',['sdk/typescript/src/browser_sdk.ts:2492','sdk/typescript/src/browser_sdk.ts:2517','sdk/typescript/src/browser_sdk.ts:1396']),
        ('Local wait and transport close',['sdk/python/connect_sdk/client.py:780','sdk/typescript/src/browser_sdk.ts:4281']),
        ('Explicit Python HTTP',['sdk/python/connect_sdk/sdk_http.py:103'])]:
        add('Adapter/'+label,'SDK transport',label,refs[0],[],['transport'],'Boundary',
            'Check transport-specific support before using the signed native path as evidence.',refs)
    expectations=read(EXPECTATIONS)['actions']
    for action in audit['actions']:
        name=action['object']+'.'+action['action']
        require(action['wire']==expectations[name]['wire'], 'Review model wire set '+name)
        add('Action/'+name,'Action',name,'docs/developer/connect-voip3-uctp-design.html#verbs',action['methods'],
            action['flows'],'Scope',action['scope'],action['refs'])
    closure=runpy.run_path(str(ROOT/'scripts/check-transaction-closure.py'))
    closed=closure['closure']()
    numbered=json.loads((ROOT/'docs/developer/connect-validation-ids.json').read_text())['TX']
    for key,title,groups,ids,owner,cost,*_ in mapping['tx']:
        finding=tx[key]
        state,note=finding['status'].title(),finding['finding']+' '+finding['writes']
        if (done:=closed.get(f'TX-{numbered.index("TX/"+key)+1:03}')):
            state=done[0]
            note=(f'Measured with refusal, replay and recovery on Linux aarch64 at {done[1][:9]}. Load sweeps are still '
                  'owed. The earlier audit said: '+note)
        add('TX/'+key,'Transaction',title,'docs/developer/connect-runtime-contract-audit.html#'+key,by_flow[key],
            [key],state,note,finding['refs'])
    for w in wires.values():
        verb=w['verb']
        bound,flows=wire_links(verb)
        flows+= [family[k['id'].split('/')[0].removeprefix('ORCH-')] for k in w['chart'] if k['id'] not in retired]
        refs=evidence([i for group in ('sdk','managed_sdk','browser_sdk','service','server','related_application') for i in w.get(group,[])])
        fields, assertions=wire_fields[verb]
        add('UCTP/'+verb,'Wire',verb,'contracts/schemas/uctp-envelope-2.schema.json#/properties/type/enum',
            bound,flows,'Open' if w['gaps'] else ('Source' if bound else 'Boundary'),
            w['direction']+'. '+(w['notes']+' '+' '.join(w['gaps'])).rstrip()+'\n'+fields,refs+assertions)
    ice=runpy.run_path(str(ROOT/'scripts/check-linux-ice-profile.py'))
    pinned.update([ice['RECEIPT'], 'scripts/check-linux-ice-profile.py'])
    uncalled=json.loads((ROOT/'docs/developer/connect-chart-callers.json').read_text())['events']
    # Rows of a private consultation that a test on a running server has applied.
    consulting={v['id'] for v in chart['transitions'] if v['id'] not in retired
                and 'Session.consultation' in {*v['from'],*v['assign']}}
    served,linux_rows=runpy.run_path(str(ROOT/'scripts/check-consultation-proof.py'))['bindings'](consulting)
    assert served.keys()<=consulting,'Server proof names a row that no consultation runs: '+str(served.keys()-consulting)
    admission=runpy.run_path(str(ROOT/'scripts/check-consultation-admission.py'))
    library=admission['library_only']()
    for row,number in zip(chart['transitions'],mapping['ruleLines'],strict=True):
        flow=mapping['ruleFlows'].get(row['id'], family[row['family'].removeprefix('ORCH-')])
        match=[key for verb,key in by_wire.items() if row['on']==verb or row['on'].startswith(verb+':')]
        flows=[flow]
        if row['id'] in retired:
            add(row['id'],'Historical rule',row['on'],'orchestration/connect.yaml:'+str(number),[],flows,
                'Boundary','Superseded for current dispatch. Retained for historical interpretation only.')
            continue
        # Movement is selected by two command families. The shared
        # executor also drives physical publication and Session end.
        # Handoff never enters the receiver drain specific to replacement.
        selection = set(row['from'].get('Connection.selection', []))
        if selection & {'reserving', 'cancellingReservation', 'preparing', 'publishPending', 'uncertain'}:
            if row['on'].startswith('move.') or row['on'].startswith('physical-publication'):
                if 'replace' not in flows:
                    flows.append('replace')
                if row['on'] != 'physical-publication' and 'handoff' not in flows:
                    flows.append('handoff')
            elif row['on'].startswith('consult.handoff-revoked-at-cut'):
                flows.append('handoff')
        elif (row['on'].startswith('consult.handoff-')
              or row['id'] in ('ORCH-NOTIFY/repeat-notice','ORCH-NOTIFY/ack','ORCH-NOTIFY/expire')
              or row['on'] == 'move.target-withdrawn' and 'successor' in selection):
            flows.append('handoff')
        elif row['on'] == 'move.session-ended' and 'draining' in selection:
            flows.append('replace')
        flows.extend(sorted(reviewed_flows.get(row['id'], set()) - set(flows)))
        # A rule that no product code asks for proves nothing about the server.
        reason=uncalled.get(row['on'])
        if row['id']=='ORCH-REPAIR/candidate':
            require(reason, 'Review enabled incremental candidate dispatch')
            refs,commit=ice['bindings'](row)
            add(row['id'],'YAML v3',row['on'],'orchestration/connect.yaml:'+str(number),match or related(flows),flows,
                'Boundary',f'U6-REQ-0168 permits full SDP in v0. Linux ARM64 at {commit} verified signaling host '
                'acceptance with complete gathering configured and refusal of trickle ICE. The server does not '
                'submit individual candidates. YAML-089 and COS-T07 dispatch remain unqualified. '+reason,refs)
            continue
        if row['id'] in admission['LIBRARY'].values() and library:
            require(row['id'] not in served, 'Library rule observed on a server '+row['id'])
            said=('The only server caller asks for a saved consultation, so the signed service uses YAML-181 then YAML-182. '
                  if row['id']==admission['DIRECT'] else
                  'The server orders this by the conversation\'s write lock. The rule is exercised in the library. ')
            add(row['id'],'YAML v3',row['on'],'orchestration/connect.yaml:'+str(number),match or related(flows),flows,
                'Boundary',f'Library only. {said}Linux aarch64 at {library[:9]} never observed this rule. '
                'This does not qualify the rule on a server.')
            continue
        # Lease maintenance has no direct SDK verb. The membership family
        # is shared with participant operations, which never dispatch these events.
        associations = [] if row['id'].startswith('ORCH-MEMBER/binding-') else match or related(flows)
        said='Not proven. No server code asks the chart for this rule. '+reason+' · ' if reason else ''
        if not reason and row['id'] in consulting:
            seen=served.get(row['id'])
            said='Applied on a running server by '+', '.join(seen)+'. · ' if seen else 'Not proven on a server: no test on a running server has applied this rule. · '
            if row['id'] in linux_rows:
                said=f"Linux aarch64 at {linux_rows[row['id']][:9]}. Execution only. "+said
            reason=not seen
        add(row['id'],'YAML v3',row['on'],'orchestration/connect.yaml:'+str(number),associations,flows,
            'Open' if reason else 'Scope',said+row['proof']+' · '+', '.join(row['guards'])+' → '+', '.join(row['emit'])+
            ' · '+', '.join(row['contract_paths'])+'. Verify actual dispatch in the transaction audit.')
    for q in ledger['verification']['requirements']:
        flows=[t[0] for t in mapping['tx'] if int(q['id'][4:]) in map(int,t[3].split())]
        add(q['id'],'Requirement',q['title'],'docs/developer/connect-orchestration-state-machine-plan.json',
            related(flows),flows,'Scope' if flows else 'Boundary',' · '.join(q['tasks']+q['proof_ids']+
            [c['id'] for c in q['test_cases']]+q['contract_refs']))

    # Cross-language declaration aliases and non-command Rust entry points.
    aux=supplemental()
    aux.update({
        'Stream.send_data':('message',[(SDK+'data.rs:170','Client::request'),
            (STORE+'transitions/native_streams/data.rs:35','data::stage')]),
        'Stream.receive_data':('notice',[(SDK+'worker/data.rs:357','receive_data')]),
        'Client.connect':('transport',[(CLIENT+'canonical.rs:187','CanonicalClient::open')]),
        'Client.connect_configured':('transport',[(CLIENT+'sdk.rs:190','Client::connect')]),
        'Client.restore':('read',[(SDK+'operation.rs:249','OperationReference::parse')])
    })
    shared_alias={
        'Client.operations':'Client.recover','Client.conversations':'Client.conversation_by_id',
        'Conversation.participants':'Conversation.participant_by_id','Conversation.sessions':'Conversation.session_by_id',
        'Connection.streams':'Connection.stream_by_id','Session.connections':'Session.connection_by_id'
    }
    for key,src in signatures.items():
        method,note=sdk_scope(key,direct)
        refs=[src]
        if method:
            flows=rows['SDK/'+method]['flows']
            state='Source'
            if key.endswith('.refresh'):
                refs.append(SDK+'snapshot.rs:12')
        elif key in aux:
            flow,extra=aux[key]
            flows=[flow]
            refs.extend(ref for ref,_ in extra)
            note=' → '.join([key,*(fn for _,fn in extra)])
            state='Boundary'
            if key=='Client.restore':
                flows=[]
                state='Local'
                note+=' · reconstruction is local and performs no command.'
            elif key=='RawCanonical.request':
                note+=' · dynamic dispatch depends on the validated envelope. See the wire rows.'
            elif key=='Stream.send_data':
                note+=' · typed data has its own payload and binding. It cannot inherit private text proof.'
        elif key.startswith('AdministrativeClient.') and key.split('.')[1] in ('connect','connect_configured','close'):
            flows=['identity']
            state='Boundary'
            note='Separate trusted administrative client and transport lifecycle.'
        elif key in ('Client.from_authenticated_peer','EventStream.close','InvitationStream.close',
                     'EventStream.snapshot','Connection.native_negotiation','Connection.native_reconciliation'):
            flows=['transport'] if key.startswith('Client.') else ['notice']
            state='Boundary'
            note='Scoped lifecycle or locally retained state. Check ownership at the transport boundary.'
        else:
            flows=[]
            state='Local'
            note='SDK-local value, validation, accessor or handle. No independent server mutation assigned.'
        bound=[method] if method else []
        if key=='Session.answer_consultation':
            refs.extend(['contracts/private-consultation.md:290', 'sdk/python/connect_sdk/sdk_connections.py:127',
                         'sdk/typescript/src/node_connections.ts:261', 'sdk/typescript/src/browser_sdk.ts:3349'])
        if key=='Connection.prepared_consultation':
            refs.extend(['contracts/private-consultation.md:290', 'sdk/python/connect_sdk/sdk_connections.py:147',
                         'sdk/typescript/src/node_connections.ts:306'])
            note='Local record ID from the signed offer result. No grant or new command. The browser does not expose this field.'
        if key=='Session.codec_reconciliation':
            bound=AGGREGATE_METHODS
            flows=sorted({f for m in bound for f in rows['SDK/'+m]['flows']})
            refs.extend(AGGREGATE_BINDINGS)
            state='Boundary'
            note='Read a server-created operation from the original policy receipt. This local accessor creates no work.'
        add('Rust/'+key,'Rust SDK',key,src,bound,flows,state,note,refs)
    for lang,owner,name,ref in declarations():
        path=lang+'/'+owner
        if not name:
            add('Type/'+path,'SDK type',owner,ref,status='Boundary',
                note='Declaration shape. Compare fields and negative fixtures separately from execution.')
            continue
        key=normalize(owner,name)
        alias=shared_alias.get(key,key)
        if owner=='OperationKinds':
            alias='Client.operation_kinds'
        dest=rows.get('Rust/'+alias)
        if dest:
            note='Counterpart '+alias+'. '+dest['note']
            if alias!=key:
                note='Language collection or property. '+note
            refs=dest['refs']
            bound=dest['methods']
            flows=dest['flows']
            state=dest['status']
            if owner=='OperationKinds':
                if name=='session_codec_reconcile':
                    handle=rows['Rust/Session.codec_reconciliation']
                    bound,flows=handle['methods'],handle['flows']
                    refs=refs+handle['refs']
                    note='Descriptor for an existing policy aggregate. Restore under the saved Session scope and check current authority on observation.'
                else:
                    bound=[by_wire[name.replace('_','.')]]
                    flows=rows['SDK/'+bound[0]]['flows']
                    note='Saved command descriptor on Client.operation_kinds. No command is issued by reading this property.'
        elif owner=='Cancellation':
            note='CancellationToken is re-exported by the Rust crate. Cancelling a local wait cannot cancel a durable operation.'
            refs=[CLIENT+'sdk.rs:150']
            if name=='wait_cancelled':
                refs.append('sdk/python/connect_sdk/sdk_types.py:113')
                note='An asynchronous local cancellation signal wakes current and late waiters without cancelling the durable operation.'
            bound,flows,state=[],[],'Local'
        elif name=='__aenter__':
            note='Python context-manager entry has no independent wire command.'
            refs=['sdk/python/connect_sdk/client.py:798']
            bound,flows,state=[],[],'Local'
        else:
            note='No verified counterpart in the Rust handle index.'
            refs=[]
            bound,flows,state=[],[],'Open'
        if alias in ('Operation.wait', 'Operation.wait_until_ready'):
            ready = alias == 'Operation.wait_until_ready'
            if lang == 'typescript':
                refs = [*refs, 'sdk/typescript/src/node_sdk.ts:2037' if ready else 'sdk/typescript/src/node_sdk.ts:2056',
                        'sdk/typescript/src/browser_sdk.ts:1804' if ready else 'sdk/typescript/src/browser_sdk.ts:1773']
            elif lang == 'python':
                refs = [*refs, 'sdk/python/connect_sdk/client.py:205' if ready else 'sdk/python/connect_sdk/client.py:213']
        add('Decl/'+path+'.'+name,'SDK declaration' ,owner+'.'+name,ref,bound,flows,state,note,refs)
    for name,ref in [('BrowserConnection','sdk/typescript/src/browser_sdk.ts:4306'),('BrowserVoiceSession','sdk/typescript/src/browser_voice.ts:488'),
                     ('BrowserVideoSession','sdk/typescript/src/browser_video.ts:34')]:
        add('ICE/'+name,'SDK variant',name+'.restartIce',FROZEN+'#/webrtc_ice_restart',[],['repair'],'Boundary',
            'Browser adapter signals a restart. Historical result decoding in other bindings does not grant restart capability.',
            [ref,'sdk/typescript/src/browser_webrtc_signaling.ts:252',
             STORE+'transitions/native_streams/ice.rs:43',STORE+'transitions/native_streams/ice.rs:598'])
    # Two public inputs share the same operation kind and wire command.
    variants=routes['session.invite']['variants']
    require(set(variants)=={'open','extend'} and master['methods'][6]['id']=='session.invite'
            and master['existing_session_invitation']['canonical_type']=='session.invite'
            and master['existing_session_invitation']['result']==methods['session.invite']['await_result'],
            'Review invitation variants against the frozen SDK')
    for name,item in variants.items():
        add('Invite/'+name,'SDK variant',item['title'],FROZEN+'#'+item['source'],
            ['session.invite'],['invite'],'Source',item['description'])
    # Target preparation is an adapter exchange, never another frozen SDK method.
    # Bind every supported profile to the actual producer and the selected phase.
    prep_path='docs/developer/connect-preparation-bindings.json'
    profiles=read(prep_path)
    names=['private-audio','handoff-preparation','replacement-preparation','replacement-media',
           'replacement-ready','replacement-public-video-ready','replacement-public-video-bridge-ready']
    require([v['profile'] for v in profiles]==['connect-'+v+'-v1' for v in names],
            'Review the exact preparation variants in contract order')
    def bind(pair):
        path, symbol=pair
        found=[n for n,line in enumerate(lines(path),1) if symbol in line]
        require(len(found)==1 and symbol, 'Review preparation binding '+path+' '+symbol)
        return path+':'+str(found[0])
    rules={r['id'] for r in chart['transitions']}-retired_rules()
    ordinary=''.join(lines(SDK+'connections.rs'))
    for field in ('private_consultation','handoff_preparation','replacement_preparation'):
        require('"'+field+'"' in ordinary, 'Typed offer must refuse '+field)
    for n,profile in enumerate(profiles):
        name=profile['profile']
        refs=[bind(entry) for entry in profile['entries']]
        server=bind(profile['server'])
        checks=[bind(check) for check in profile['checks']]
        expected=['session.consult','session.handoff']+['connection.replace']*5
        phases=['ORCH-CONSULT/consult.prepared','ORCH-CONNECTION-PREPARE/target-owned-preparation']
        phases+=['ORCH-REPLACE/prepare']*2+['ORCH-REPLACE/request-publish']*3
        require(profile['owner']==expected[n] and profile['selector']==phases[n] and phases[n] in rules
                and len(set(refs))==[1,3,3,3,4,1,1][n] and checks, 'Crossed preparation phase '+name)
        require(all(ref.startswith(('crates/connect-client/','sdk/typescript/src/browser_')) for ref in refs)
                and server.startswith(('crates/connect-service/','crates/connect-store/')), 'Preparation must name a client and a receiver')
        require(('crates/connect-client/' in ' '.join(refs))==(n<5)
                and ('sdk/typescript/' in ' '.join(refs))==(n>0), 'Wrong preparation transport '+name)
        producer=profile['entries'][0][0]
        if n==1: producer=CLIENT+'canonical/private_audio.rs'
        require(name in '\\n'.join(lines(producer)), 'Missing preparation producer '+name)
        add('Prepare/'+name,'SDK variant',name,prep_path+'#/'+str(n),
            [profile['owner'],'connection.offer'],[wires[profile['owner']]['flow'],'offer'],
            'Boundary',profile['description']+' Ordinary offer extensions cannot select this profile. '+profile['selector'],
            [*refs,server,*checks])
    # Frozen SDK specification properties. Link the review scope without
    # claiming that a referenced function enforces every field in an object.
    topics={'conversation_close':['conversation.close'],'message_history':['message.history'],
            'message_read':['message.read'],'private_send':['message.private'],'participant_admission':['participant.add','participant.update','participant.remove'],
            'topology':['session.invite','session.accept','session.reject','session.cancel','session.update','session.end','session.invite',
                        'session.consult','session.consult.return','session.handoff','connection.replace'],
            'create':['conversation.create'],'session_invite':['session.invite'],
            'session_lifecycle':[k for k in methods if k.startswith('session.')],
            'conversation':['participant.add','participant.update','participant.remove','conversation.close','session.handoff'],
            'stream':['stream.subscribe','stream.unsubscribe','connection.update'],'session':['conversation.snapshot'],
            'private-send':['message.private'],'consultation':['session.consult','session.consult.return'],
            'handoff':['session.handoff'],'device-move':['connection.replace'],'recovery':['operation.status'],
            'incoming-invitation':['session.invite','session.accept'],'cancel-wait-versus-operation':['operation.cancel']}
    policy={
        'admin_client_separate':'AdministrativeClient.provision','raw_canonical_access_available':'RawCanonical.request',
        'native_media_frames_are_ephemeral_not_journal_mutations':'Stream.send_rtp',
        'capabilities_advertised_are_not_qualified_media':'Capabilities.require',
        'remote_cancel_has_separate_decision_id':'Operation.cancel','wait_cancel_is_not_remote_cancel':'Operation.wait',
        'ack_is_not_media_readiness':'Operation.wait_until_ready','saved_control_intent_before_first_write':'Operation.reference',
        'stable_logical_id_across_uncertainty':'Client.recover','current_authorization_on_every_replay':'Operation.status',
        'unknown_is_not_failure_or_success':'Operation.status',
        'no_implicit_retry_or_transport_downgrade_after_uncertainty':'Client.recover'}
    for group,value in master.items():
        if group=='methods':
            continue
        parts=value.items() if isinstance(value,dict) else enumerate(value) if isinstance(value,list) else [('',value)]
        for k,v in parts:
            path=group+('/'+pointer(k) if k!='' else '')
            label=str(v) if isinstance(k,int) and isinstance(v,str) else str(k)
            bound,flows,refs=[],[],[]
            if group in ('wire_rules','revision_families','required_application_outlines'):
                bound=topics.get(label,[])
            elif group=='existing_session_invitation':
                bound=['session.invite']
                refs=audit['actions'][9]['refs']
            elif group=='session_codec_reconciliation':
                bound=AGGREGATE_METHODS
                refs=rows['Rust/Session.codec_reconciliation']['refs']
            elif group=='webrtc_ice_restart':
                flows=['repair']
                refs=['sdk/typescript/src/browser_sdk.ts:4306']
            elif group in ('saved_reference','operation_states','operation_semantics','operation_scope'):
                bound=['operation.status','operation.cancel','operation.reconcile']
                refs=[SDK+'operation.rs:249',SDK+'operation.rs:557',SDK+'decisions.rs:61']
            elif group=='rules':
                dest=rows.get('Rust/'+policy.get(k,''))
                if dest:
                    bound,flows,refs=dest['methods'],dest['flows'],dest['refs']
            elif group=='session_snapshot':
                bound=['conversation.snapshot']
            elif group=='handles':
                label=v['name']
                refs=[p for name,p in signatures.items() if name.startswith(label+'.')]
            if not flows:
                flows=sorted({f for key in bound for f in rows['SDK/'+key]['flows']})
            add('Spec/'+path,'SDK specification',group+' '+label,FROZEN+'#/'+path,bound,flows,
                'Scope' if refs or flows else 'Boundary',preview(v),refs)
    # Every artifact has a fingerprint. Detailed items below inherit shape
    # fields under the displayed section, declaration or JSON pointer.
    for p in files:
        past=inventory[p]
        add('File/'+p[10:],'Artifact',past['kind'],p,status='Boundary',
            note=past['target_owner']+' · sha256 '+digest(p))
        if p.endswith('.md'):
            body=lines(p)
            heads=[(i,l[3:].strip()) for i,l in enumerate(body,1) if l.startswith('## ')]
            prior={r['heading']:r for r in previous['prose_sections'] if r['source']==p}
            for n,(start,h) in enumerate([(1,'Preamble'),*heads]):
                end=heads[n][0]-1 if n<len(heads) else len(body)
                old=prior.get(h,{})
                # Preserve allocated IDs when an earlier section grows.
                # Source locations below always use the actual heading position.
                anchors={('contracts/device-replacement.md','What viewers of a moving person see'):1229,
                         ('contracts/connect-operations.md','Runtime ownership and journal checkpoints'):166,
                         ('contracts/connect-events.md','Returning during reconnect grace'):131,
                         ('contracts/connect-events.md','Who is alone'):29,
                         ('contracts/private-consultation.md','When someone is gone'):103,
                         ('contracts/private-consultation.md','Read an earlier private transcript'):180,
                         ('contracts/private-consultation.md','When the remote leaves'):216,
                         ('contracts/private-consultation.md','How long the private audio lasts'):230,
                         ('contracts/private-consultation.md','Answer a consultation'):273,
                         ('contracts/connect-operations.md','Ringing time of outgoing calls'):343,
                         ('contracts/connect-operations.md','Reservations of an unknown operation'):363,
                         ('contracts/connect-transitions.md','Consulting after a handoff'):361,
                         ('contracts/connect-operations.md','Operation notices'):144,
                         ('contracts/connect-transitions.md','Session membership during negotiation'):338,
                         ('contracts/connectors/profile-v2.md','Replacement route lifetime'):115}
                key=old.get('id','Section/'+p[10:]+'/'+str(anchors.get((p,h),start)))
                linked=[k for k,x in tx.items() if any(r.startswith(p+':') and
                        start<=int(r.split(':')[1])<=end for r in x['refs'])]
                proposed=sorted({family[f.removeprefix('ORCH-')] for f in old.get('transition_refs',[])})
                scope=linked or proposed
                note=f'Lines {start}–{end}. '+('Transaction review cites this section.' if linked else
                    'Prior family classification requires review.' if scope else 'Review at the document boundary.')
                if (p,h)==('contracts/connectors/profile-v2.md','Replacement route lifetime'):
                    require({'replace','transport'}<=set(linked), 'Missing route lifetime transaction')
                    note+=' Preparation and a physical loss subscription must both be available.'
                elif not old:
                    note+=' New section outside the baseline section map.'
                add(key,'Contract section',h,p+':'+str(start),related(scope),scope,
                    'Scope' if scope else 'Boundary',note)
            continue
        if not p.endswith('.json') or p==FROZEN:
            continue
        data=read(p)
        stem=p[10:-5]
        if stem=='uctp-gate-6-requirements':
            clauses={q['id']:q for q in previous['uctp_clauses']}
            for i,item in enumerate(data['requirements']):
                prev=clauses[item['id']]
                require(all(prev[k]==v for k,v in item.items()),'Revisit '+item['id'])
                flows=sorted({family[g.removeprefix('ORCH-')] for g in prev['transition_refs']})
                add(item['id'],'UCTP clause',item['heading'],p+f'#/requirements/{i}',related(flows),flows,
                    'Scope' if flows else 'Boundary',item['classification']+' · '+item['owner_component']+' · '+
                    ', '.join(item['implementation_items']+prev['boundary_refs'])+' · '+item['verification']['case_id'])
            for i,r in enumerate(data['resolutions']):
                add('Resolution/'+str(i),'Resolution',r.get('id',str(i)),p+f'#/resolutions/{i}',
                    status='Boundary',note=preview(r)[:260])
            continue
        if stem.startswith('openapi-'):
            for path,options in data['paths'].items():
                for verb,op in options.items():
                    if verb not in ('get','post','put','patch','delete','head','options'):
                        continue
                    name=op.get('operationId',verb+' '+path)
                    live=[h for h in mapping['http'] if h['operationId']==name]
                    flows=sorted({o['flow'] for h in live for o in h['operations']})
                    add('API/'+stem+'/'+name,'OpenAPI operation',verb.upper()+' '+path,
                        p+'#/paths/'+pointer(path)+'/'+verb,related(flows),flows,
                        'Scope' if live else 'Boundary','Registered operation ID.' if live else
                        'Reference or family projection. No separate live registration by this operation ID.',
                        [h['registration'] for h in live])
            for group,value in data.get('components',{}).items():
                for name in value:
                    suffix='/components/'+pointer(group)+'/'+pointer(name)
                    add('API/'+stem+suffix,'OpenAPI component',name,p+'#'+suffix,
                        status='Boundary',note='Schema or shared component. Validate its fields against the consumers of this reference.')
            for extension in data:
                if extension.startswith('x-'):
                    add('API/'+stem+'/'+extension,'OpenAPI extension',extension,p+'#/'+extension,
                        status='Boundary',note='Profile constraint or generation provenance.')
            continue
        if '/fixtures/' in p:
            sample=data if isinstance(data,dict) else {}
            verb=sample.get('type')
            bound,flows=wire_links(verb) if isinstance(verb,str) else ([],[])
            if stem=='fixtures/problem-status-kinds':
                bound=list(methods)
                flows=sorted({f for k in bound for f in rows['SDK/'+k]['flows']})
            add('Fixture/'+stem,'Fixture',Path(p).stem,p,bound,flows,'Scope' if flows else 'Boundary',
                'Input, expected result or refusal fixture. Never execution evidence.')
            continue
        for name,value in (data.items() if isinstance(data,dict) else [('items',data)]):
            if isinstance(value,list):
                children=enumerate(value)
            elif isinstance(value,dict):
                children=value.items()
            else:
                children=[('',value)]
            for sub,obj in children:
                path=pointer(name)+('/'+pointer(sub) if sub!='' else '')
                q=obj if isinstance(obj,dict) else {}
                env=q.get('envelope')
                verb=env.get('type') if isinstance(env,dict) else q.get('template')
                bound,flows=wire_links(verb) if isinstance(verb,str) else ([],[])
                label=q.get('id') or q.get('name') or path
                if name in ('cases','task_cases') and 'sample' in q:
                    label=q['sample']['op']
                    if label=='membership':
                        label+='.'+q['sample']['request']['change']['action']
                    if label=='message_receipt':
                        label+='.'+q['sample']['state']
                    flows=[x['flow'] for h in mapping['http'] if h['operationId']=='executeNamedApplicationOperation'
                           for x in h['operations'] if x['name']==label]
                    if name=='task_cases':
                        label+='.'+q['sample']['request']['command']['action']
                add('Item/'+stem+'/'+path,'Vector' if name=='vectors' else 'Structured contract',str(label),
                    p+'#/'+path,bound,flows,'Scope' if flows else 'Boundary',
                    str(name)+' · '+past['target_owner']+(' · expected refusal' if q.get('valid') is False else ''))
    for h in mapping['http']:
        for op in h['operations']:
            name=op['name']
            flow=op['flow']
            bound,_=wire_links(name)
            key=h['operationId']+'/'+name
            refs=re.findall(r'[\w./-]+\.(?:rs|ts|py):\d+',op.get('implementation','')+' '+op.get('sdk',''))
            add('HTTP/'+key,'HTTP variant',h['method']+' '+h['path']+' · '+name,h['openapi'],
                bound,[flow],'Source',op.get('implementation','')+' '+op.get('sdk',''),refs)
    # The SDK function of every HTTP endpoint (scripts/lib/sdk_http_functions.py). A row is Open
    # until the Rust package declares the function; then it cites that declaration.
    import sys
    sys.path.insert(0,str(ROOT/'scripts/lib'))
    import sdk_http_functions
    require(not sdk_http_functions.table_problems(ROOT),'Stale SDK function table. Run scripts/check-sdk-http-parity.py')
    sdk_sources=sorted((ROOT/'crates/connect-client/src').glob('sdk/**/*.rs'))+[ROOT/'crates/connect-client/src/sdk.rs']
    for index,q in enumerate(read(sdk_http_functions.CONTRACT)['rows']):
        if 'id' not in q or q['have'] or 'SDKHTTP/'+q['id'] in rows:
            continue
        wanted=re.compile(r'\bfn '+re.escape(q['rust'].rsplit('::',1)[-1])+r'\b')
        refs=[str(f.relative_to(ROOT))+':'+str(n) for f in sdk_sources
              for n,text in enumerate(f.read_text().splitlines(),1) if wanted.search(text)][:1]
        add('SDKHTTP/'+q['id'],'SDK HTTP function',q['name']+' → '+q['endpoint'],sdk_http_functions.CONTRACT+'#/rows/'+str(index),
            (),rows['HTTP/'+q['key']]['flows'],'Source' if refs else 'Open',
            q['params']+' → '+q['result']+' · '+q['surfaces']+(' · '+q['note'] if q['note'] else ''),refs)
        # The Rust handle index calls a function it has no command for local. This one calls the server.
        handle=rows.get('Rust/'+q['rust'].replace('::','.'))
        if handle and handle['status']=='Local' and refs and handle['source']==refs[0]:
            handle.update(status='Source',flows=rows['HTTP/'+q['key']]['flows'],
                          note='Calls '+q['endpoint']+'. The signature and its limits stand in SDKHTTP/'+q['id']+'.')
    # Index direct SQL text at reviewed locations and in enclosing Rust functions.
    # Dynamic SQL, generated tables and external calls cannot be inferred here.
    footprint=STORE+'authority_writer_boundary/footprints.json'
    tables={name:(footprint+'#/all_tables/'+name) for name in read(footprint)['all_tables']}
    for f in sorted((ROOT/'crates/connect-durable/migrations').glob('*.sql')):
        for n,line in enumerate(f.read_text().splitlines(),1):
            found=re.match(r'CREATE TABLE (durable_\w+)',line)
            if found:
                tables[found[1]]=f'{f.relative_to(ROOT)}:{n}'
    require(len(tables)==168,'Revisit Store or durable table inventories')
    statements=defaultdict(lambda:defaultdict(set))
    verbs=defaultdict(set)
    sql=re.compile(r'\b(INSERT(?: OR (?:IGNORE|REPLACE))? INTO|UPDATE|DELETE FROM|JOIN|FROM) (\w+)')
    def record(ref,keys):
        line=location(ref)
        if line.startswith('//'):
            return
        for op,name in sql.findall(line):
            if name in tables:
                statements[name][ref].update(keys)
                verbs[name].add(op)
    for key,item in rows.items():
        for ref in item['refs']:
            if ref.startswith((STORE,DURABLE)):
                record(ref,item['methods'])
        if item['kind'] not in ('Call · store','Call · durable'):
            continue
        filename,num=item['source'].split(':')
        src=lines(filename)
        declaration=re.compile(r'^( *)(?:pub(?:\([^)]*\))? )?(?:async )?fn (\w+)')
        for start in range(int(num)-1,-1,-1):
            m=declaration.match(src[start])
            if m:
                if m[2] in item['title']:
                    for pos in range(start,len(src)):
                        if src[pos]==m[1]+'}':
                            break
                        record(filename+':'+str(pos+1),item['methods'])
                break
    for t,ref,targets in [
        ('durable_journal_facts',DURABLE+'session_journal.rs:1256',['invite','reply','change','handoff','consult','decision','offer','control','select','replace']),
        ('durable_journal_deliveries',DURABLE+'session_journal.rs:1326',['invite','reply','change','handoff','consult','offer','control','select','replace']),
        # Inventory the unmounted writer as a boundary. The installed
        # transition sink writes to the two append sites above. Function
        # scans still expose any shared helper that mentions these tables.
        ('durable_operations',DURABLE+'operations.rs:620',[]),
        ('durable_operation_outcomes',DURABLE+'operations.rs:275',[]),
        ('durable_external_effects',DURABLE+'external_effects.rs:233',[]),
        ('journal',STORE+'journal_append.rs:134',['member','room','message','handoff','consult','offer','control','select','replace']),
        ('journal',STORE+'transitions/rows.rs:743',['decision'])]:
        require(t in location(ref),'Lost SQL binding '+ref)
        record(ref,related(targets)+(['session.end'] if t.startswith('durable_journal_') else
                                     ['connection.end'] if t=='journal' and 'append.rs' in ref else []))
    for name,source in sorted(tables.items()):
        sites=statements[name]
        bound=sorted({key for keys in sites.values() for key in keys})
        flows=sorted({flow for key in bound for flow in rows['SDK/'+key]['flows']})
        label='Durable' if name.startswith('durable_') else 'Store'
        add('SQL/'+name,'SQL table',name,source,bound,flows,'Scope' if bound else 'Boundary',
            label+' · '+(', '.join(sorted(verbs[name])) or 'No literal in the indexed evidence')+
            '. Candidate SQL sites only. A branch or shared helper can mention unrelated tables. Absence cannot prove disuse.',sorted(sites))
    for key, field in contract_fields().items():
        add(key,field['kind'],field['title'],field['source'],field['methods'],field['flows'],
            field['status'],field['note'],field['refs'])
    pinned.update(['sdk/tests/codec_reconciliation.json','sdk/tests/saved_continuations.json',
                   'sdk/tests/reference_cases.json','contracts/application-http-dispatch.json'])
    findings=DOC/'connect-contract-gaps.json'
    gaps=read(findings)
    require({g['id'] for g in gaps if g.get('source_corrected')}=={'ALIGN-001','ALIGN-002','ALIGN-003','ALIGN-004','ALIGN-005','ALIGN-006','ALIGN-007','ALIGN-008','ALIGN-009','ALIGN-010','ALIGN-011','ALIGN-012','ALIGN-013','ALIGN-014','ALIGN-015','ALIGN-016','ALIGN-017','ALIGN-018','ALIGN-019','ALIGN-020','ALIGN-021','ALIGN-022','ALIGN-023','ALIGN-024','ALIGN-025','ALIGN-026','ALIGN-027','ALIGN-028','ALIGN-029','ALIGN-030','ALIGN-031','ALIGN-032','ALIGN-033','ALIGN-034','ALIGN-035','ALIGN-036','ALIGN-037','ALIGN-038','ALIGN-039','ALIGN-040','ALIGN-041','ALIGN-042','ALIGN-043','ALIGN-044','ALIGN-045','ALIGN-046','ALIGN-047','ALIGN-048','ALIGN-049','ALIGN-050','ALIGN-051','ALIGN-052','ALIGN-053'},
            'Review finding dispositions and their evidence')
    for n,g in enumerate(gaps):
        require(g['id']==f'ALIGN-{n+1:03d}', 'Keep finding IDs stable')
        require(g['priority'] in (1,2) and g['refs'] and g['review'] and g['observation'],g['id'])
        add(g['id'],'Gap',g['title'],'docs/developer/connect-contract-gaps.json#/'+str(n),
            g['methods'],g['flows'],'Source' if g.get('source_corrected') else 'Open',g['observation']+' '+g['review'],g['refs'])
        require(g['first'] in LAYERS and g['alignment'].strip(), 'Direction '+g['id'])
        rows[g['id']].update(first=g['first'],alignment=g['alignment'],priority=g['priority'],category=g['category'],review=g['review'],note=g['observation'])
    require({k for q in gaps for k in q['flows']}==tx.keys(),'Missing transaction in gap register')
    pinned.update(['docs/developer/connect-yaml-review-links.json','docs/developer/connect-sdk-routes.json','docs/developer/connect-runtime-contract-audit.json',
                   'docs/developer/session-runtime-transactions.html','docs/developer/connect-orchestration-contract-audit.json'])
    return audit,rows,pinned,mapping


def verify_webrtc_offers(rows):
    # Both phases share a class, source file and YAML selector. The method
    # which emits the marker distinguishes allocation from the media offer.
    path='sdk/typescript/src/browser_webrtc_replacement.ts'
    source=lines(path)
    for phase in ('preparation','media'):
        name='connect-replacement-'+phase+'-v1'
        refs=rows['Prepare/'+name]['refs']
        sites=[int(ref.rsplit(':',1)[1]) for ref in refs if ref.startswith(path+':')]
        require(len(sites)==1, 'Missing WebRTC producer '+name)
        start=sites[0]-1
        end=next((n for n in range(start+1,len(source)) if source[n]=='    }'),None)
        require(end is not None and re.match(r'^    (?:async )?\w+\(',source[start])
                and any('profile: "'+name+'"' in line for line in source[start+1:end]),
                'Crossed WebRTC producer '+name)


def verify(rows):
    verify_webrtc_offers(rows)
    expected=contract_fields()
    actual={key:value for key,value in rows.items() if value['kind']=='Contract field' or key.startswith('Field/')}
    require(actual.keys()==expected.keys(),'Incomplete contract field or variant inventory')
    for key, field in expected.items():
        require(actual[key]==field,'Changed pointer, shape, consumer or counterexample '+key)
    sdk={row['id'][4:] for row in rows.values() if row['kind']=='SDK method'}
    flow={row['id'][3:] for row in rows.values() if row['kind']=='Transaction'}
    index=defaultdict(set)
    rust=defaultdict(set)
    for key,row in rows.items():
        require(key==row['id'],f'Identifier mismatch {key}')
        require(set(row['methods'])<=sdk and set(row['flows'])<=flow,'Orphan reference '+key)
        for method in row['methods']:
            index[method].add(key)
        for ref in row['refs']:
            location(ref)
            rust[ref].add(key)
    declared_routes = read(DOC/'connect-sdk-routes.json')
    wanted={m['id'] for m in read(FROZEN)['methods']}
    require(sdk==wanted,'Incomplete SDK IDs')
    problems=rows['Fixture/fixtures/problem-status-kinds']
    require(set(problems['methods'])==wanted and set(problems['flows'])==
            {f for k in wanted for f in rows['SDK/'+k]['flows']},
            'Incomplete shared SDK problem fixture coverage')
    contract=read(FROZEN)
    kinds={m['canonical_type'].replace('.','_'):[m['id']] for m in contract['methods']
           if m['logical_operation_id_required']}
    aggregate=contract['session_codec_reconciliation']
    require(len(kinds)==24 and aggregate['command']=='session.codec-reconcile'
            and aggregate['descriptor']=='session_codec_reconcile','Unreviewed operation descriptor')
    kinds[aggregate['descriptor']]=AGGREGATE_METHODS
    aggregate_flows={f for m in AGGREGATE_METHODS for f in rows['SDK/'+m]['flows']}
    accessor_row=rows['Rust/Session.codec_reconciliation']
    for ref,needle in AGGREGATE_BINDINGS.items():
        require(needle in location(ref),'Wrong aggregate source '+ref)
    def verify_aggregate(key):
        entry=rows[key]
        require(entry['methods']==AGGREGATE_METHODS and set(entry['flows'])==aggregate_flows
                and set(entry['refs']) >= {accessor_row['source'],*AGGREGATE_BINDINGS},
                'Incorrect aggregate binding '+key)
    verify_aggregate('Rust/Session.codec_reconciliation')
    for language in ('rust','python','typescript'):
        prefix=f'Decl/{language}/OperationKinds.'
        fields={key[len(prefix):]:v for key,v in rows.items() if key.startswith(prefix)}
        require(fields.keys()==kinds.keys(),'Incomplete operation descriptors in '+language)
        for name,methods in kinds.items():
            flows={f for method in methods for f in rows['SDK/'+method]['flows']}
            field=fields[name]
            require(field['methods']==methods and set(field['flows'])==flows and field['refs'],
                    'Wrong descriptor binding '+prefix+name)
        accessor='codecReconciliation' if language=='typescript' else 'codec_reconciliation'
        verify_aggregate(f'Decl/{language}/Session.{accessor}')
        verify_aggregate(prefix+aggregate['descriptor'])
    for field in aggregate:
        verify_aggregate('Spec/session_codec_reconciliation/'+field)
    for key in wanted:
        targets=[rows[k] for k in index[key]]
        types={q['kind'] for q in targets}
        api=rows['SDK/'+key]
        require({'SDK declaration','Wire','Call · client','Call · service'}<=types and
                bool(types & {'Call · store','Call · durable','Call · runtime'}),'Broken route '+key)
        require(len(api['flows'])==1,'Missing primary flow '+key)
        if key in REVISION_SIX:
            # A declaration of a different Conversation method is insufficient.
            for language in ('rust','python','typescript'):
                handle=api['target'] if language=='typescript' else REVISION_SIX[key]
                declaration=rows.get(f'Decl/{language}/{handle}')
                require(declaration and declaration['methods']==[key] and declaration['flows']==api['flows'],
                        'Wrong declaration '+key+' in '+language)
        require({'Rust SDK','Managed wrapper'}<=types and len(api['refs'])==4 and api['status']=='Source',
                'Missing public bindings '+key)
        require(any(r['source']==api['refs'][0] for r in targets if r['kind']=='Rust SDK'),'Rust owner mismatch '+key)
        require(rows['Bridge/'+key]['methods']==[key] and rows['Bridge/'+key]['source'].startswith(SDK+'helper'),
                'Wrong managed owner '+key)
        expect=[k for k in index[key] if rows[k]['kind'].startswith('Call · ')]
        require(sorted(expect)==[f'{key}/{n:02d}' for n in range(1,len(expect)+1)],'Non-contiguous route '+key)
        for k in expect:
            item=rows[k]
            step = declared_routes[key]['chain'][int(k.rsplit('/',1)[1])-1]
            expected_refs = [step['ref'], *step.get('branch_refs', [])]
            require(item['methods']==[key] and item['source']==step['ref']
                    and item['refs']==expected_refs and len(set(expected_refs))==len(expected_refs)
                    and item['flows']==api['flows'] and all(k in rust[ref] for ref in expected_refs),
                    'Wrong reverse method '+k)
    docs={}
    for item in rows.values():
        path,sep,ptr=item['source'].partition('#/')
        if sep and path.endswith('.json'):
            if path not in docs:
                docs[path]=read(path)
            node=docs[path]
            for token in ptr.split('/'):
                token=token.replace('~1','/').replace('~0','~')
                node=node[int(token)] if isinstance(node,list) else node[token]
    counts=Counter(q['kind'] for q in rows.values())
    for kind,n in {'SDK declaration':298,'SDK method':28,'SDK type':287,'Wire':70,'SQL table':168,
                   'Rust SDK':200,'Action':21,'Requirement':63,'YAML v3':263,'Historical rule':35,'Artifact':174,
                   'UCTP clause':207,'HTTP variant':102,'SDK HTTP function':64,'Transaction':27,'Contract section':182}.items():
        require(counts[kind]==n,f'Review {kind} count {counts[kind]} vs {n}')
    return counts


def negative_checks(rows):
    # Use isolated copies. Fail closed if a broken association is accepted.
    for key,change in [('SDK/session.accept',{'refs':[]}),('SDK/participant.add',{'flows':['unowned']}),
                       ('session.end/01',{'methods':['session.accept']}),('Bridge/events',{'refs':['missing.rs:1']}),
                       ('SDK/message.history',{'status':'Open'}),('Decl/python/Conversation.close',None),
                       ('Rust/Session.codec_reconciliation',{'flows':[]}),
                       ('Decl/typescript/Session.codecReconciliation',{'refs':[]}),
                       ('Spec/session_codec_reconciliation/observation',{'refs':[]}),
                       ('Decl/rust/OperationKinds.session_codec_reconcile',{'methods':['operation.reconcile']}),
                       ('Decl/typescript/OperationKinds.message_send',{'methods':['message.read']}),
                       ('Decl/python/Session.codec_reconciliation',{'methods':['session.update']}),
                       ('Spec/session_codec_reconciliation/command',{'methods':['operation.reconcile']}),
                       ('UCTP/session.end',None),('SDK/message.private',None),
                       ('Prepare/connect-replacement-media-v1',{'refs':rows['Prepare/connect-replacement-preparation-v1']['refs']}),
                       ('Field/SDK/session_codec_reconciliation/record_id',{'refs':[]}),
                       ('Field/SDK/session_snapshot/intent',{'refs':[]}),
                       ('Field/SDK/problem/409/state/reconciliation_required',{'refs':[]}),
                       ('Fixture/fixtures/problem-status-kinds',{'methods':['session.accept']}),
                       ('Field/SDK/saved_reference/scope',{'methods':['session.accept']}),
                       ('Field/openapi-application-http/components/schemas/Request_session_observations/properties/session_id',None),
                       ('Field/openapi-application-http/components/schemas/ApplicationOutcome/oneOf/0',{'note':'wrong shape'})]:
        altered=rows.copy()
        if change is None:
            del altered[key]
        else:
            altered[key]={**rows[key],**change}
        try:
            verify(altered)
        except (ValueError,FileNotFoundError,KeyError):
            continue
        raise ValueError('Adversarial check accepted '+key)
    print('Twenty-three induced errors detected, including crossed producers, lost codec fields and missing SDK problem bindings.')


def csv_table(rows):
    out=io.StringIO(newline='')
    writer=csv.writer(out,lineterminator='\n')
    fields=['id','kind','title','source','methods','flows','status','note','refs','priority','category','review']
    writer.writerow(fields)
    for r in rows.values():
        values=[' | '.join(r[k]) if isinstance(r.get(k),list) else str(r.get(k,'')) for k in fields]
        writer.writerow(["'"+v if v.startswith(('=','+','-','@')) else v for v in values])
    return out.getvalue()


REVIEW = DOC / 'connect-transaction-review.json'
KINDS = {'merge', 'remove', 'conditional', 'outside', 'keep', 'redesign'}
LAYERS = ('Model', 'Contract', 'YAML', 'Server', 'SDK', 'Evidence')


def step_numbers(spec, count):
    result = []
    for part in spec.split(','):
        require(re.fullmatch(r'[1-9]\d*(?:-[1-9]\d*)?', part), 'Bad site range '+spec)
        start, _, end = part.partition('-')
        first, last = int(start), int(end or start)
        require(first <= last <= count and (not result or first > result[-1]), 'Invalid site '+spec)
        result.extend(range(first, last+1))
    return result


def chart_tokens(authority):
    return list(dict.fromkeys(token.rstrip('.') for token in re.findall(
        r'ORCH-[A-Z-]+(?:/[\w.:-]+)?', authority['yaml'])))


def verify_review(review, audit, rows, paths):
    routes = read(DOC/'connect-sdk-routes.json')
    methods, groups = review['methods'], review['groups']
    require(review['product'] == audit['product'], 'Review baseline changed')
    require(groups.keys() == audit['transactions'].keys(), 'Transaction scope changed')
    require(methods.keys() == routes.keys(), 'Review every method')
    paths.add(str(REVIEW.relative_to(ROOT)))

    def references(refs, prefix=''):
        require(refs, 'Missing review evidence')
        for ref in refs:
            require(ref.startswith(prefix) and location(ref), 'Missing review line '+ref)
            paths.add(ref.split(':')[0])

    rules = {k for k, row in rows.items() if row['kind'] == 'YAML v3'}
    rules.update(key.split('/')[0] for key in list(rules))
    for key, group in groups.items():
        require(group['kind'] in KINDS and len(group['path']) >= 2 and all(group['path']), key)
        require(all(group[f].strip() for f in ['action','saving','guard','impact','case','baseline','comparison']), key)
        for action in group.get('supports', []):
            require('Action/'+action in rows, 'Missing supporting action '+action)
        references(group['refs'])
        a = group['authority']
        require(a['model'] and a['contract'] and a['yaml'], 'Missing authority for '+key)
        references(a['refs'], 'docs/developer/connect-voip3-uctp-design.html:')
        references(a['contracts'], 'contracts/')
        tokens = chart_tokens(a)
        require((tokens or 'outside' in a['yaml'].lower()) and set(tokens) <= rules,
                'Missing rule or unclassified boundary '+key+' '+str(set(tokens)-rules))
        require(any(row['kind']=='Gap' and key in row['flows'] for row in rows.values()),
                'Missing gap disposition '+key)
    for method, item in methods.items():
        chain = routes[method]['chain']
        raw = json.dumps(chain,sort_keys=True,separators=(',',':')).encode()
        require(hashlib.sha256(raw).hexdigest() == item['route_sha256'], 'Re-review route '+method)
        previous = 0
        for end, label in item['stages']:
            require(previous < end <= len(chain) and label.strip(), 'Invalid stage '+method)
            previous = end
        require(previous == len(chain) and item['moves'], 'Incomplete review '+method)
        classified = set()
        for move in item['moves']:
            require(move['kind'] in KINDS and move['why'] and move['guard'], method)
            references(move['refs'])
            for n in step_numbers(move['steps'], len(chain)):
                classified.add(n)
                ref = rows[f'{method}/{n:02d}']
                require(ref['source'] == chain[n-1]['ref'] and ref['methods']==[method], ref['id'])
        require(len(classified) == len(chain), 'Unclassified source sites on '+method)


def review_controls(review, audit, rows):
    def alter(data):
        return data['methods']['session.invite']
    for mutate in [lambda x: x['groups'].pop('read'),
                   lambda x: x['methods'].pop('events'),
                   lambda x: alter(x)['stages'].pop(),
                   lambda x: alter(x)['moves'].pop(0),
                   lambda x: alter(x)['moves'][0].update(steps='2-1'),
                   lambda x: alter(x).update(route_sha256='stale'),
                   lambda x: x['groups']['invite']['authority'].update(yaml='ORCH-INVITE/missing')]:
        copy = json.loads(json.dumps(review))
        mutate(copy)
        try:
            verify_review(copy, audit, rows, set())
        except ValueError:
            continue
        raise ValueError('Invalid transaction review accepted')
    print('Detected missing group, missing method, lost stage, unclassified site, reversed range, stale route and missing rule.')


def transaction_data(review, audit, rows, mapping):
    # Derive both directions from the verified graph. Never copy step labels or method ownership by hand.
    for key, _, _, _, owner, _, _, budget, _ in mapping['tx']:
        g = review['groups'][key]
        g.update(target=owner, budget=budget, writes=audit['transactions'][key]['writes'],
                 runtime=audit['transactions'][key]['runtime'], rules=chart_tokens(g['authority']),
                 gaps=[r['id'] for r in rows.values() if r['kind']=='Gap' and r['status']=='Open' and key in r['flows']])
        for method in rows['TX/'+key]['methods']:
            item = review['methods'][method]
            item['flow'] = key
            item['sites'] = []
            first = 1
            for index, (end, label) in enumerate(item['stages'], 1):
                for n in range(first, end+1):
                    item['sites'].append(dict(stage=index, moves=[]))
                first = end+1
            for index, move in enumerate(item['moves'], 1):
                move['id'] = f'{method}/R{index:02d}'
                move['numbers'] = step_numbers(move['steps'], len(item['sites']))
                for n in move['numbers']:
                    item['sites'][n-1]['moves'].append(index-1)
    review['metrics'] = audit['metrics']
    for row in rows.values():
        if row['kind'] == 'Action':
            row['support'] = [key for key,g in review['groups'].items() if row['title'] in g.get('supports',[])]
    return review


def review_csv(review, rows):
    out = io.StringIO(newline='')
    writer = csv.writer(out, lineterminator='\n')
    columns = 'type flow method id sites stage title disposition proposal potential_saving guard evidence model contract yaml current_owner current_sql target_owner target_budget gaps cost_area comparison_case source_estimate target_comparison supports journal_branches'.split()
    writer.writerow(columns)

    def emit(kind, flow, **fields):
        fields.update(type=kind, flow=flow)
        def cell(value):
            v = ' | '.join(value) if isinstance(value,list) else str(value)
            return "'"+v if v.startswith(('=','+','-','@')) else v
        writer.writerow([cell(fields.get(k,'')) for k in columns])

    for key, g in review['groups'].items():
        a = g['authority']
        tx = rows['TX/'+key]
        emit('Transaction', key, id=tx['id'], method=tx['methods'], title=' → '.join(g['path']),
             disposition=g['kind'], proposal=g['action'], potential_saving=g['saving'], guard=g['guard'],
             evidence=a['refs']+a['contracts']+g['refs'], model=a['model'], contract=a['contract'],
             yaml=a['yaml'], current_owner=g['runtime'], current_sql=g['writes'], target_owner=g['target'],
             target_budget=g['budget'], gaps=g['gaps'], cost_area=g['impact'], comparison_case=g['case'],
             source_estimate=g['baseline'], target_comparison=g['comparison'], supports=g.get('supports',[]),
             journal_branches=[f"{v['id']} ({v['scope']}) {v['count']} appends / {v['writes']} INSERTs"
                               for v in review['journal'][key]['variants']])
        for method in tx['methods']:
            item = review['methods'][method]
            for n, site in enumerate(item['sites'],1):
                r = rows[f'{method}/{n:02d}']
                moves = [item['moves'][i]['id'] for i in site['moves']]
                emit('Site', key, method=method, id=r['id'], sites=n, stage=item['stages'][site['stage']-1][1],
                     title=r['title'], disposition=moves, evidence=r['source'])
            for move in item['moves']:
                emit('Proposal', key, method=method, id=move['id'], sites=move['steps'], disposition=move['kind'],
                     proposal=move['why'], guard=move['guard'], evidence=move['refs'])
    for row in rows.values():
        if row['kind']=='Gap':
            emit('Gap', row['flows'], method=row['methods'], id=row['id'], title=row['title'],
                 disposition=row['first'], proposal=row['alignment'], guard=row['review'], evidence=row['refs'])
    return out.getvalue()


JOURNAL = DOC / 'connect-journal-checkpoints.json'
TABLES = ['durable_journal_facts', 'durable_journal_deliveries']
# These are descriptions of durable evidence, never a dispatch policy.
PHASES = {'local':'Immediate', 'accept':'Admission', 'dispatch':'Admission + BatchAttempt',
          'issue':'Attempt', 'observe':'Observation', 'settle':'Settlement (open)',
          'complete':'Settlement (terminal)', 'final':'Final', 'unknown':'Unknown',
          'repair':'New recovery evidence'}
SCOPES = {'command':'Command', 'event':'Separate event', 'child':'Child operation',
          'segment':'Partial route', 'profile':'Unbatched example'}


def journal_costs(source, audit, paths):
    """Derive SQL counts for named branches. Never accept editable totals or custom SQL."""
    require(source['format']=='connect/journal-checkpoints/1' and source['product']==audit['product'],
            'Checkpoint source version')
    require(source['tables']==TABLES and source['max_writes_per_append']==2, 'Journal-only write budget')
    flows=source['flows']
    require(list(flows)==list(audit['transactions']), 'Review every transaction in order')
    paths.add(str(JOURNAL.relative_to(ROOT)))
    def evidence(refs):
        require(refs, 'Missing checkpoint sources')
        for ref in refs:
            require(location(ref), 'Missing checkpoint line '+ref)
            paths.add(ref.partition(':')[0])
    evidence(source['refs'])
    result={}
    for key, group in flows.items():
        evidence(group['refs'])
        require(group['live'] and set(group['related'])<=flows.keys()-{key}, 'Check owner or children '+key)
        variants={}
        for branch in group['variants']:
            code=branch['id']
            name=key+'/'+code
            require(re.fullmatch('[a-z-]+',code) and code not in variants, 'Duplicate branch '+name)
            require(set(branch)=={'id','branch','scope','why','checkpoints'} and branch['branch'] and
                    branch['scope'] in SCOPES and branch['why'], 'Incomplete branch '+name)
            points=[]
            for point in branch['checkpoints']:
                require(set(point)=={'phase','addressed','fact'} and point['fact'].strip() and
                        point['phase'] in PHASES and type(point['addressed']) is bool, 'Invalid batch '+name)
                writes=1+int(point['addressed'])
                points.append({**point,'label':PHASES[point['phase']], 'writes':writes})
            sequence=' '.join(p['phase'] for p in points)
            # The examples use a single chain of attempts. A partial route can start on an existing original.
            valid={'','local','repair','accept final','dispatch complete','dispatch observe complete',
                   'dispatch unknown complete','dispatch settle issue complete','accept issue observe complete'}
            if name == 'replace/installed-phone':
                # The SIP INVITE and device cut are independently issued.
                # Only the terminal append supplies both dispositions.
                require(branch['scope']=='profile' and sequence=='accept issue issue complete',
                        'Telephone dial and cut must precede their common result')
                valid.add(sequence)
            if name == 'change/aggregate':
                require(sequence == 'accept final' and branch['scope'] == 'command', 'Codec admission belongs in the policy batch')
            if sequence.startswith('issue '):
                require(branch['scope']=='segment', 'Missing original '+name)
                valid.update({'issue complete','issue settle final','issue settle issue settle'})
            require(sequence in valid or re.fullmatch(r'accept (issue settle )*(issue complete|issue settle final)',sequence),
                    'Inconsistent journal evidence '+name)
            require((key not in {'read','history','transport','notice'} or not points), 'Write on read-only path '+name)
            variants[code]={**branch,'checkpoints':points,'id':name,'scope':SCOPES[branch['scope']],
                            'count':len(points),'writes':sum(p['writes'] for p in points)}
        require(variants and next(iter(variants.values()))['scope']=='Command', 'Missing main case '+key)
        counts=[v['count'] for v in variants.values()]
        category=('No append' if not max(counts) else 'One at most' if max(counts)==1 else
                  'Multiple' if min(counts)>1 else 'Depends on branch')
        result[key]={**group,'category':category,'variants':list(variants.values())}
    # Critical counterexamples to over-batching or reintroducing per-phase writes.
    checks={'offer/signed':[2,2], 'offer/queued':[2,1,2], 'replace/reserved':[1,1,2],
            'replace/installed-phone':[1,1,1,2], 'replace/installed-device':[1]*8+[2],
            'replace/ready':[1,2], 'repair/restart':[1,1,2], 'end/teardown':[1,2],
            'external/unknown':[1,1,2], 'external/private-result':[1,1], 'history/page':[], 'signal/send':[1,1,1],
            'change/policy':[2], 'change/aggregate':[2,1]}
    found={v['id']:[p['writes'] for p in v['checkpoints']] for g in result.values() for v in g['variants']}
    require(len(found)==67 and all(found.get(k)==v for k,v in checks.items()), 'Checkpoint scenarios changed')
    return result


def journal_controls(source,audit):
    def case(data,key):
        return data['flows'][key]['variants'][0]['checkpoints']
    for mutate in [lambda x:x['flows'].pop('admin'),
                   lambda x:x['tables'].append('durable_operations'),
                   lambda x:x.update(max_writes_per_append=3),
                   lambda x:case(x,'invite')[0].update(extra_sql='UPDATE'),
                   lambda x:case(x,'read').extend(case(x,'invite')),
                   lambda x:case(x,'control').pop(0),
                   lambda x:case(x,'offer')[0].update(addressed=False),
                   lambda x:x['flows']['change']['variants'][1]['checkpoints'][1].update(addressed=True),
                   lambda x:x['flows']['change']['variants'][1]['checkpoints'][0].update(phase='dispatch'),
                   lambda x:x['flows']['repair']['variants'][1]['checkpoints'].pop(1)]:
        altered=json.loads(json.dumps(source))
        mutate(altered)
        try:
            journal_costs(altered,audit,set())
        except ValueError:
            continue
        raise ValueError('Invalid checkpoint map accepted')
    print('Ten checkpoint controls caught scope, table, ceiling, extra SQL, read, attempt, delivery, codec and custody errors.')


def journal_csv(review,rows):
    out=io.StringIO(newline='')
    writer=csv.writer(out,lineterminator='\n')
    writer.writerow(['transaction','branch_id','scope','branch','checkpoint','phase','evidence_to_commit',
                     'fact_inserts','delivery_inserts','writes_here','branch_appends','branch_writes',
                     'why','rust_state','related_flows','transaction_sdk_methods','authority','open_items'])
    for key, g in review['journal'].items():
        tx=rows['TX/'+key]
        for branch in g['variants']:
            for n,point in enumerate(branch['checkpoints'] or [None],1):
                values=[tx['title'],branch['id'],branch['scope'],branch['branch'],n if point else 0,
                        point['label'] if point else 'No append',point['fact'] if point else '',
                        int(bool(point)),int(bool(point and point['addressed'])),point['writes'] if point else 0,
                        branch['count'],branch['writes'],branch['why'],g['live'],' | '.join(g['related']),
                        ' | '.join(tx['methods']),' | '.join(g['refs']),' | '.join(review['groups'][key]['gaps'])]
                writer.writerow(["'"+v if isinstance(v,str) and v.startswith(('=','+','-','@')) else v for v in values])
    return out.getvalue()



EXPECTATIONS = DOC / 'connect-action-expectations.json'


def fingerprint(data):
    return hashlib.sha256(json.dumps(data,sort_keys=True,separators=(',',':')).encode()).hexdigest()


PLAN = DOC/'connect-journal-validation-plan.md'


def sdk_index(rows):
    """Render the public list in contract order with stable drill-down links."""
    methods=[r for r in rows.values() if r['kind']=='SDK method']
    primary={m['flows'][0] for m in methods}
    mutations=sum(m['logical_id'] for m in methods)
    def link(view, key):
        return f'[`{key}`](connect-contract-master.html#{view}={key})'
    lines=[f'**{len(methods)} methods map to {len(primary)} primary transaction groups.** '
           f'{mutations} require a logical operation ID. The remaining calls are '
           +', '.join('`'+m['methods'][0]+'`' for m in methods if not m['logical_id'])+'.',
           '', '| Frozen method ID | TypeScript target | UCTP command | Primary group | Awaited result | Coverage |',
           '| --- | --- | --- | --- | --- | --- |']
    for m in methods:
        route=link('route',m['methods'][0])
        group=link('review',m['flows'][0])
        coverage='Shared sources'
        lines.append(f"| {route} | `{m['target']}` | `{m['wire']}` | {group} | `{m['await_result']}` | {coverage} |")
    return '\n'.join(lines)


def check_sdk_index(rows, write):
    plan=PLAN.read_text()
    start='<!-- sdk-transactions:start -->'
    end='<!-- sdk-transactions:end -->'
    require(plan.count(start)==plan.count(end)==1 and plan.index(start)<plan.index(end),
            'Expected one SDK transaction index in the plan')
    left,body=plan.split(start)
    _,right=body.split(end)
    unassigned=Counter(r['flows'][0] for r in rows.values() if r['kind']=='Transaction' and not r['methods'])
    remaining=right.split('### SDK acceptance',1)[0]
    referrals=re.findall(r'^\| \[`(\w+)`\]\(connect-contract-master\.html#review=\1\) \| .+ \|$',remaining,re.M)
    require(Counter(referrals)==unassigned,'Review all groups without a primary frozen method')
    updated=left+start+'\n\n'+sdk_index(rows)+'\n\n'+end+right
    if write and updated!=plan:
        PLAN.write_text(updated)
    require(PLAN.read_text()==updated,'Stale SDK transaction list. Review the mapping before --write.')


def verify_actions(expected, rows, mapping, journal, paths):
    """Review inputs are independent of --write. Stable associations alone cannot prove runtime behavior."""
    paths.add(str(PLAN.relative_to(ROOT)))
    plan=PLAN.read_text()
    require(plan.count('### SDK transactions\n')==1 and '[SDK transactions by method](#sdk-transactions)' in plan,
            'Missing SDK transactions heading or contents link')
    sections=re.split(r'^## [1-6]\. (\w+)\b',plan,flags=re.M)
    require(tuple(sections[1::2])==LAYERS, 'Plan must follow the authority order')
    assigned=[(code,layer) for layer,body in zip(sections[1::2],sections[2::2])
              for code in re.findall(r'ALIGN-\d+',body)]
    require(Counter(assigned)==Counter((r['id'],r['first']) for r in rows.values() if r['kind']=='Gap'),
            'Assign each gap to its first review layer exactly once')
    for ref,anchor in re.findall(r'\]\(([^)#]+)(?:#([^)]*))?\)',plan):
        require((DOC/ref).is_file(),'Missing plan link '+ref)
        resolved=(DOC/ref).resolve().relative_to(ROOT).as_posix()
        if re.fullmatch(r'L\d+',anchor):
            location(resolved+':'+anchor[1:])
        elif ref=='validation/storage.html' and re.fullmatch(r'TX-[0-9]{3,}',anchor):
            keys=read('docs/developer/connect-validation-ids.json')['TX']
            pos=int(anchor[3:])-1
            require(0<=pos<len(keys) and keys[pos] in rows and keys[pos][3:] in journal['flows'],
                    'Unknown or retired plan transaction '+anchor)
        elif ref=='validation/proof.html' and re.fullmatch(r'RTEST-[0-9]{3,}',anchor):
            from runtime_validation_receipts import references
            tests=references(read('docs/developer/connect-validation-ids.json'))
            reviews=read('docs/developer/connect-runtime-change-review.json')['reviews']
            bound={tuple(check) for item in reviews.values() for check in item['checks']}
            require(tests.get(anchor) in bound, 'Unknown or retired plan regression '+anchor)
        elif ref=='validation/storage.html' and re.fullmatch(r'JRN-[0-9]{3,}',anchor):
            keys=read('docs/developer/connect-validation-ids.json')['JRN']
            pos=int(anchor[4:])-1
            known={'Journal/'+key+'/'+v['id'] for key,g in journal['flows'].items() for v in g['variants']}
            require(0<=pos<len(keys) and keys[pos] in known, 'Unknown checkpoint '+anchor)
        elif ref=='validation/sdk.html' and re.fullmatch(r'(SDK|VAR)-[0-9]{3,}',anchor):
            prefix,number=anchor.split('-')
            keys=read('docs/developer/connect-validation-ids.json')[prefix]
            pos=int(number)-1
            kind='SDK method' if prefix=='SDK' else 'SDK variant'
            require(0<=pos<len(keys) and rows.get(keys[pos],{}).get('kind')==kind,
                    'Unknown or retired plan entry '+anchor)
        elif ref=='validation/contracts.html' and re.fullmatch(r'C[0-9]{3,}-[0-9]{3,}',anchor):
            # Contract chapters render their anchors from the ID register.
            register=read('docs/developer/connect-validation-ids.json')
            prefix,number=anchor.split('-')
            keys=register.get(prefix,[])
            document,position=int(prefix[1:])-1,int(number)-1
            require(0<=document<len(register['C']) and 0<=position<len(keys),
                    'Unknown plan field '+anchor)
            field=rows.get(keys[position],{})
            require(field.get('kind')=='Contract field' and
                    field['source'].partition('#')[0]==register['C'][document],
                    'Retired or crossed contract field '+anchor)
        elif ref=='validation/rules.html' and re.fullmatch(r'YAML-[0-9]{3,}',anchor):
            # The browser builds deep links from the immutable ID register.
            keys=read('docs/developer/connect-validation-ids.json')['YAML']
            pos=int(anchor[5:])-1
            require(0<=pos<len(keys) and rows.get(keys[pos],{}).get('kind')=='YAML v3',
                    'Unknown or retired plan selector '+anchor)
        elif ref=='connect-contract-master.html' and '=' in anchor:
            view,key=anchor.split('=',1)
            require(view in ('route','review') and ('SDK/' if view=='route' else 'TX/')+key in rows,
                    'Missing SDK route or transaction '+anchor)
        elif anchor:
            page=ROOT/'scripts/contract-master-template.html' if ref=='connect-contract-master.html' else DOC/ref
            require(f'id="{anchor}"' in page.read_text(),'Missing plan anchor '+ref+'#'+anchor)
        if resolved.startswith('contracts/'):
            require(resolved in expected['sources'], 'Unreviewed plan source '+ref)
    design='docs/developer/connect-voip3-uctp-design.html'
    require(digest(design)==expected['model_sha256'],'Review changed VoIP 3 design and action promises')
    model=(ROOT/design).read_text().split('id="verbs"',1)[1].split('</table>',1)[0]
    names=[obj+'.'+verb for obj,verbs in re.findall(r'<tr><td>(\w+): ([^<]+)</td>',model)
           for verb in verbs.replace(' (slides)','').split(', ')]
    actions=expected['actions']
    require(names==list(actions) and len(names)==21 and fingerprint(model)==expected['model_table_sha256'],
            'Review the VoIP 3 action vocabulary and scope')
    paths.update([design,str(EXPECTATIONS.relative_to(ROOT))])
    sdk=read(FROZEN)
    require(sdk['revision']==expected['sdk_revision'], 'Review frozen SDK revision')
    require(expected['sources'].keys()==contract_paths(),'Check complete contract inventory')
    for path,signature in expected['sources'].items():
        require(path.startswith('contracts/') and digest(path)==signature, 'Review changed contract '+path)
        paths.add(path)
    chart=read('orchestration/connect.yaml')
    require(chart['model_version']==3 and fingerprint(chart)==expected['yaml_sha256'],
            'Review v3 inputs, guards, ordering, effect and transition changes')
    require(digest(SUPERSEDED)==expected['superseded_sha256'], 'Review runtime rule exclusions')
    require(fingerprint(journal)==expected['journal_sha256'], 'Review changed checkpoint plan')
    public=set()
    direct=set()
    for name, intent in actions.items():
        row=rows['Action/'+name]
        require(intent['must'] and intent['reject'] and intent['boundary'] and intent['contract'],name)
        require(all(intent[k]==row[k] for k in ['methods','flows']), 'Check action route '+name)
        require(intent['wire'] and all('UCTP/'+v in rows for v in intent['wire']), 'Unknown wire '+name)
        related=intent.get('related_methods',{})
        require(all(k in expected['methods'] and expected['methods'][k]['flow'] in intent['flows']
                    for k in intent['methods']), 'Missing SDK transaction for '+name)
        indirect={k for k in intent['methods'] if expected['methods'][k]['wire'] not in intent['wire']}
        require(set(related)==indirect and all(why.strip() for why in related.values()),
                'Explain indirect SDK links for '+name)
        for ref in intent['contract']:
            require(ref.partition(':')[0] in expected['sources'] and location(ref),ref)
        require(bool(intent['rules'])==(name not in ('Conversation.continue','Conversation.resume','Stream.flow')),
                'Check composition and observation scope '+name)
        require(all(i in rows and rows[i]['kind']=='YAML v3' for i in intent['rules']),name)
        associated={flow for rule in intent['rules'] for flow in rows[rule]['flows']}-set(intent['flows'])
        require(associated==set(expected['related_rule_flows'].get(name,[])), 'Wrong rule owner '+name)
        public.update(row['methods'])
        direct.update(row['flows'])
    require(set(journal['flows'])-direct==set(expected['supporting_flows']), 'Unclassified supporting flow')
    methods=expected['methods']
    require(set(methods)-public==set(expected['shared_methods']) and public<=methods.keys() and
            methods.keys()=={m['id'] for m in sdk['methods']},'Unclassified or missing SDK method')
    for method in sdk['methods']:
        k=method['id']
        spec=methods[k]
        require(spec['wire']==method['canonical_type'] and spec['result']==method['result'] and
                spec['logical_id']==method['logical_operation_id_required'], 'Review SDK scope and result '+k)
        require(rows['SDK/'+k]['flows']==[spec['flow']] and k in rows['TX/'+spec['flow']]['methods']
                and k in rows['UCTP/'+spec['wire']]['methods'], 'Wrong wire or owner '+k)
    ledger_data=read(DOC/'connect-orchestration-state-machine-plan.json')
    ledger=ledger_data['verification']['requirements']
    requirements={r['id']:r for r in ledger}
    mapped=set()
    for key, _, _, numbers, _, cost, *_ in mapping['tx']:
        tx=rows['TX/'+key]
        require(any(ref.startswith('crates/') for ref in tx['refs']), 'No product source '+key)
        maximum=max(len(v['checkpoints']) for v in journal['flows'][key]['variants'])
        if maximum>1:
            wanted='E'
        elif maximum:
            wanted='P' if key in {'identity','admin'} else 'A'
        else:
            wanted='R' if key=='history' else 'Z'
        require(cost==wanted, 'Stale transaction budget '+key)
        for number in numbers.split():
            rid='CO-R'+number.zfill(3)
            mapped.add(rid)
            require(key in rows[rid]['flows'], 'Missing requirement edge '+rid)
    require(set(requirements)-mapped==set(expected['shared_requirements']), 'Review cross-cutting requirements')
    for rid,r in requirements.items():
        require({case['kind'] for case in r['test_cases']}=={'positive','counterexample'},rid)
    require(fingerprint(mapping['tx'])==expected['transactions_sha256'], 'Review transaction labels and budgets')
    require(fingerprint(expected)==ledger_data['runtime_contract_review']['validation_requirements_sha256'],
            'Review changed top-down links against the authorities before updating the ledger fingerprint')
    return requirements


def action_controls(expected,rows,mapping,journal):
    for mutate in [lambda p:p['actions'].pop('Stream.pause'),
                   lambda p:p['actions']['Message.receive'].update(reject=''),
                   lambda p:p['actions']['Session.end'].update(rules=['ORCH-END/missing']),
                   lambda p:p['actions']['Session.end'].update(rules=['ORCH-CREATE/request']),
                   lambda p:p['actions']['Session.start'].update(rules=['ORCH-SESSION-START/open-solo']),
                   lambda p:p['sources'].pop('contracts/device-replacement.md'),
                   lambda p:p['actions']['Conversation.open'].update(flows=['invite']),
                   lambda p:p['actions']['Stream.flow'].pop('related_methods'),
                   lambda p:p['actions']['Message.receive']['related_methods'].update(events=''),
                   lambda p:p['methods']['events'].update(wire='session.invite'),
                   lambda p:p['methods']['session.end'].update(result='Conversation'),
                   lambda p:p['supporting_flows'].pop('identity'),
                   lambda p:p.update(journal_sha256='wrong')]:
        altered=json.loads(json.dumps(expected))
        mutate(altered)
        try:
            verify_actions(altered,rows,mapping,journal,set())
        except ValueError:
            continue
        raise ValueError('Incorrect top-down mapping accepted')
    for column,value in [(5,'P'),(7,'Three writes')]:
        altered=json.loads(json.dumps(mapping))
        altered['tx'][0][column]=value
        try:
            verify_actions(expected,rows,altered,journal,set())
        except ValueError:
            continue
        raise ValueError('Incorrect transaction budget accepted')
    print('Fifteen top-down controls caught action, case, rule, source, route, scope and budget drift.')


def action_view(expected,rows,requirements):
    for name, intent in expected['actions'].items():
        row=rows['Action/'+name]
        reqs=[k for k in requirements if set(row['flows']).intersection(rows[k]['flows'])]
        row.update(**{k:intent[k] for k in ('must','reject','boundary','contract','rules','wire')},
                   related_methods=intent.get('related_methods',{}),
                   requirements=reqs, refs=list(dict.fromkeys(row['refs']+intent['contract'])))
    cases=[c for r in requirements.values() for c in r['test_cases']]
    return dict(cases=len(cases),unbound=sum(c['binding'] is None for c in cases),
                evidence={k:[{'id':c['id'],'bound':bool(c['binding'])} for c in r['test_cases']]
                          for k,r in requirements.items()},
                shared=expected['shared_requirements'],supporting=expected['supporting_flows'],
                helpers=expected['shared_methods'])



def verify_http_references(self_test):
    """Reject stale generated HTTP contracts even if their file hashes were refreshed."""
    canonical = read('contracts/openapi-canonical-http.json')['components']['schemas']['Problem']
    application = read('contracts/openapi-application-http.json')
    catalog = read('contracts/application-http-dispatch.json')
    inventory = read('contracts/http-endpoints.json')
    inputs = runpy.run_path(str(ROOT / 'scripts/generate-application-http-openapi.py'))['inputs']()
    mounts = runpy.run_path(str(ROOT / 'scripts/check-gate6-http-inventory.py'))['render']()

    def check(problem, schema_inputs, dispatch_inputs, endpoints):
        require(problem == canonical, 'AdmissionProblem differs from the canonical HTTP Problem')
        require(schema_inputs == dispatch_inputs == inputs,
                'Regenerate the application HTTP schema and dispatch catalog')
        require(endpoints == mounts, 'Refresh the HTTP endpoint inventory and verify every mount')

    problem = application['components']['schemas']['AdmissionProblem']
    schema_inputs = application['x-connect-generation-inputs']
    check(problem, schema_inputs, catalog['inputs'], inventory)
    if self_test:
        import copy
        for field, value in (('code', 504), ('category', 'provider')):
            incomplete = copy.deepcopy(problem)
            incomplete['properties'][field]['enum'].remove(value)
            try:
                check(incomplete, schema_inputs, catalog['inputs'], inventory)
            except ValueError:
                continue
            raise ValueError('Accepted incomplete HTTP problem ' + field)
        for arguments in ((problem, {}, catalog['inputs'], inventory),
                          (problem, schema_inputs, {}, inventory),
                          (problem, schema_inputs, catalog['inputs'], dict(inventory, inputs={}))):
            try:
                check(*arguments)
            except ValueError:
                continue
            raise ValueError('Accepted stale HTTP contract inputs')
        print('Rejected incomplete HTTP problem codes, categories and stale generated inputs.')


UNRESOLVED=('Conflict','Partial','Open')
ACCEPTED=ROOT/'docs/releases/v0.1.1-owner-accepted.json'
RELEASE_PAGE=ROOT/'docs/releases/v0.1.1.md'


def row_digest(row):
    """What the owner was shown of a row: its kind, title, status and assessment."""
    return hashlib.sha256(json.dumps([row[k] for k in ('kind','title','status','note')],ensure_ascii=False).encode()).hexdigest()


def product_version():
    return re.search(r'(?m)^version = "([^"]+)"$',(ROOT/'Cargo.toml').read_text())[1]


def owner_accepted(rows,record=None,page=None,version=None,numbers=None):
    """Rows that the owner accepted by name as limits of this version.

    Acceptance repairs nothing. The row keeps its status on every page. Only the
    strict verdict leaves it out, and only while all of this holds: the record is
    for the version being checked; the row is still unresolved and reads exactly
    as it did when the owner accepted it (status and digest); its number belongs
    to it; the record names what he said, when and where; and the release page
    tells the reader the limit in the recorded sentence, with that number.
    A changed row counts again until the owner is asked again. Nobody but the
    owner accepts, and every new entry is read by the reviewer.
    """
    if record is None:
        if not ACCEPTED.is_file():
            return {}
        record=read(ACCEPTED)
    page=' '.join((RELEASE_PAGE.read_text() if page is None else page).split())
    version=product_version() if version is None else version
    numbers=read(ROOT/'docs/developer/connect-validation-ids.json') if numbers is None else numbers
    require(set(record)=={'owner','version','rows'} and record['owner'].strip(),'Wrong owner acceptance record')
    require(record['version']=='0.1.1'==version,'Owner acceptances end with v0.1.1. This is '+version)
    found={}
    for item in record['rows']:
        require(set(item)=={'row','item','status','row_sha256','date','where','said','limit'}
                and all(isinstance(v,str) and v.strip() for v in item.values()),'Incomplete owner acceptance')
        key=item['row']
        require(key not in found,'Accepted twice: '+key)
        family=item['item'].split('-')[0]
        require(key in numbers.get(family,()) and item['item']==f'{family}-{numbers[family].index(key)+1:03}',
                f'{item["item"]} is not the number of {key}')
        require(key in rows and rows[key]['status'] in UNRESOLVED,'Accepted row is not unresolved: '+key)
        require(re.fullmatch(r'\d{4}-\d\d-\d\d',item['date']),'Acceptance needs its date: '+key)
        now=row_digest(rows[key])
        require(rows[key]['status']==item['status'] and now==item['row_sha256'],
                f'Row changed since the owner accepted it, ask again: {key} (now {rows[key]["status"]}, {now})')
        limit=' '.join(item['limit'].split())
        require(item['item'] in limit and limit in page,'Release page does not tell the accepted limit of '+key)
        found[key]=item
    return found


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--write',action='store_true',help='Render reviewed inputs, including their source fingerprints')
    parser.add_argument('--sdk-results', type=Path, help='G6-070 output folder with result.json and test logs')
    parser.add_argument('--strict',action='store_true',help='Also require no open or unqualified obligations')
    parser.add_argument('--self-test',action='store_true',help='Run negative controls on an in-memory copy')
    args=parser.parse_args()
    verify_http_references(args.self_test)
    audit,rows,paths,mapping=graph()
    review=read(REVIEW)
    verify_review(review,audit,rows,paths)
    counts=verify(rows)
    journal=read(JOURNAL)
    expected=read(EXPECTATIONS)
    requirements=verify_actions(expected,rows,mapping,journal,paths)
    review['journal']=journal_costs(journal,audit,paths)
    if args.self_test:
        runpy.run_path(str(ROOT/'scripts/check-contract-fields.py'))['counterchecks']()
        action_controls(expected,rows,mapping,journal)
        journal_controls(journal,audit)
        negative_checks(rows)
        review_controls(review,audit,rows)
    transaction_data(review,audit,rows,mapping)
    review['validation']=action_view(expected,rows,requirements)
    check_sdk_index(rows,args.write)
    payload={'review':review,'product':audit['product'],'date':audit['date'],'sources':{p:digest(p) for p in sorted(paths)},
             'rows':list(rows.values())}
    template=(ROOT/'scripts/contract-master-template.html').read_text()
    encoded=json.dumps(payload,ensure_ascii=False,separators=(',',':')).replace('<',r'\u003c')
    page=template.replace('@@DATA@@',encoded)
    for target,text in [(BASE.with_suffix('.html'),page), (BASE.with_suffix('.csv'),csv_table(rows)),
                        (REVIEW.with_suffix('.csv'),review_csv(review,rows)),
                        (JOURNAL.with_suffix('.csv'),journal_csv(review,rows))]:
        if args.write:
            target.write_text(text)
        require(target.read_text()==text,'Stale '+target.name+'. Review changed links and sources before --write.')
    calls=sum(v for k,v in counts.items() if k.startswith('Call · '))
    print(f'{len(rows)} rows including {calls} route steps, {len(paths)} fingerprinted sources. Reference checks only.')
    if args.sdk_results:
        tests = runpy.run_path(str(ROOT/'scripts/check-gate-6-sdks.py'))['verify_evidence'](args.sdk_results)
        print(f'G6-070 verified {tests} installed SDK results against this commit.')
    if args.strict:
        # The frozen API describes promises. Its historical implementation flags must stay false.
        limits=owner_accepted(rows)
        unresolved=Counter(x['kind'] for k,x in rows.items() if x['status'] in UNRESOLVED and k not in limits)
        if limits:
            print(f'{len(limits)} unresolved rows stay unresolved and are accepted by the owner as limits of this '
                  'version: '+', '.join(sorted(limits))+'.')
        if unresolved or review['validation']['unbound'] or not args.sdk_results:
            sdk = 'SDK evidence verified.' if args.sdk_results else 'Missing --sdk-results from G6-070.'
            raise SystemExit(f'Not qualified. Review unresolved links {dict(unresolved)}. '
                             f'{review["validation"]["unbound"]} unbound ledger cases. {sdk}')


if __name__=='__main__':
    main()
