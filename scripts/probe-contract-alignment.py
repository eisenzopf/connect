#!/usr/bin/env python3
"""Compare selected source shapes with current contracts using isolated local inputs.

Run with the Gate 6 verification Python. Exit 1 indicates a real disagreement.
Exit 2 indicates that a source shape changed and needs another review.
No live transport, storage or authority is exercised.
"""
import json
from pathlib import Path
import re

from jsonschema import Draft202012Validator as Validator

ROOT = Path(__file__).resolve().parents[1]
SERVICE = ROOT / 'crates/connect-service/src'


def load(path):
    return json.loads((ROOT / path).read_text())


def extract(pattern, path):
    match = re.search(pattern, path.read_text(), re.S)
    if not match:
        raise ValueError(f'Review updated source {path.relative_to(ROOT)}')
    return match[1]


def checks():
    # HTTP bearer input and peer replies differ. Start with the repository
    # vector and remove its unrelated connection scope.
    http = load('contracts/openapi-canonical-http.json')
    api = http['paths']['/v2/commands']['post']['requestBody']['content']['application/json']['schema']
    validator = Validator({'components': http['components'], **api})
    cases = load('contracts/uctp-vectors/gate6-envelope.json')['vectors']
    invite = next(x['envelope'] for x in cases if x['id']=='schema-session.invite')
    invite.pop('connid', None)
    invite['payload']['medium'] = 'voice'
    current = (SERVICE/'canonical_http.rs').read_text()
    if 'request.scope(Scope::Reply).is_some()' not in current or not validator.is_valid(invite):
        raise ValueError('Recheck the current HTTP handler or the invitation control')
    reply = invite.pop('operation_id')
    if validator.is_valid(invite):
        raise ValueError('Schema accepted a mutation without either correlation field')
    invite['in_reply_to'] = reply
    if validator.is_valid(invite):
        yield 'ALIGN-044', 'HTTP schema accepts a reply-only invitation. The bearer handler refuses reply scope.'

    # The same field must be allowed in a correlated peer response. It is
    # outside the unsigned request profile even alongside a mutation ID.
    if not Validator({'components': http['components'], '$ref': '#/components/schemas/HttpEnvelope'}).is_valid(invite):
        raise ValueError('The shared envelope lost correlated observations')
    invite['operation_id'] = reply
    if validator.is_valid(invite):
        yield 'ALIGN-044', 'HTTP schema accepts a native correlation on a command.'

    ack = next(x['envelope'] for x in cases if x['id']=='schema-ack')
    batch = dict(profile='connect/2', request_id=invite['id'], envelopes=[ack])
    replies = Validator({'components': http['components'], '$ref': '#/components/schemas/ReplyBatch'})
    if replies.is_valid(batch):
        yield 'ALIGN-044', 'HTTP reply batch allows an uncorrelated response.'
    ack['in_reply_to'] = invite['id']
    if not replies.is_valid(batch):
        yield 'ALIGN-044', 'HTTP reply batch rejects a correlated acknowledgement.'

    event = load('contracts/openapi-events.json')['components']['schemas']['SessionParticipantLeft']
    reasons = Validator(event['properties']['reason'])
    lifecycle = SERVICE / 'session_runtime/membership_journal/delivery/lifecycle/reconcile.rs'
    producer = extract(r'fn left\((.*?)\n    \}', lifecycle)
    if 'reason: cause.reason().into()' not in producer or 'membership_epoch: epoch' not in producer:
        yield 'ALIGN-042', 'The departure producer must preserve the original epoch and observed cause.'
    mapping = extract(r'fn reason\(self\).*?match self \{(.*?)\}', lifecycle.with_name('departure.rs'))
    pairs = re.findall(r'Self::(\w+)\s*=>\s*"([^"]+)"', mapping)
    required_causes = {'Leave': 'explicit-leave', 'Kicked': 'kicked', 'Transfer': 'transferred-out',
                       'Ended': 'all-connections-ended', 'Disconnected': 'disconnected'}
    if (len(pairs) != len(required_causes) or dict(pairs) != required_causes
            or reasons.is_valid('unrecognized-departure')
            or set(event['properties']['reason']['enum']) != set(required_causes.values())
            or not all(reasons.is_valid(value) for value in required_causes.values())):
        yield 'ALIGN-042', 'Departure causes differ between the observed transition and wire event.'

    # Compare field names at the producers and consumer. This is a static
    # shape check, independent of a particular outcome or transport.
    decoder = ROOT / 'crates/connect-client/src/sdk/decisions.rs'
    body = extract(r'struct WireReceipt\s*\{(.*?)\n\}', decoder)
    required = set(re.findall(r'^\s*(\w+):\s+(?!Option<)', body, re.M))
    contract = load('contracts/sdk-gate-6-api.json')['operation_semantics']['decision_receipts']
    if not required or not all(field in contract for field in required):
        raise ValueError('Review decision receipt contract and decoder')
    offer = SERVICE / 'session_runtime/offer_journal/observation.rs'
    replace = SERVICE / 'session_runtime/replace_submit.rs'
    # Inspect each caller as well as the common producer. A local override
    # would bypass the shared decision contract.
    dispatch = SERVICE / 'canonical_operations/runtime.rs'
    decisions = SERVICE / 'session_runtime/replace/decisions.rs'
    routing = dispatch.read_text()
    for owner, permission in [('owner', 'id'), ('replacer', 'permitted_record')]:
        recovered = f'{owner}.recorded_decision(caller, claim, {permission})?'
        call = rf'\b{owner}\s*\.decide\(caller, claim, target, fence\(\)\?, signal\)\s*\.await\?'
        cut = list(re.finditer(call, routing))
        if routing.count(recovered) != 1 or len(cut) != 1 or routing.index(recovered) > cut[0].start():
            raise ValueError('Review durable cancellation and replay for ' + owner)
    read = extract(r'fn respond\(&self, claim:(.*?)\n    \}', offer)
    if 'OperationAction::Get' not in read or 'cancel_reply(' in read or 'original.prepare_cancel(claim)?' not in routing:
        raise ValueError('Review offer or control decision routing')
    live = extract(r'fn cancel_reply\((.*?)\n\}', replace)
    saved = extract(r'fn record\(&self\).*?decision_record\((.*?)\n        \)', decisions)
    issue = extract(r'async fn decide\((.*?)\n    \}', decisions)
    if ('cancel_reply(operation_id, &target, now)?' not in issue or 'signal.publish()' not in issue
            or 'let committed = append(' not in issue or issue.index('append(') > issue.index('signal.publish()')):
        raise ValueError('Review cancellation publication ordering')
    def compact(text):
        return ''.join(text.split())
    if ('decision_record(cancel_operation,&target.operation_id,&target.record_id,target.state,'
            'target.cancel_requested,target.conversation_id.clone(),target.session_id.clone(),now,' not in compact(live)
            or not compact(saved).startswith('&self.operation,&self.target,&self.target_record,self.state,'
                                             'self.requested,Some(self.conversation.clone()),Some(self.session.clone()),')):
        yield 'ALIGN-001', 'The live and recovered producers must use the original target, state, CID and SID.'
    result = extract(r'fn decision_record\(.*?result:\s*Some\(serde_json::json!\(\{(.*?)\}\)', replace)
    scope = extract(r'fn decision_record\(.*?OperationRecord \{(.*?)expected_revision:', replace)
    if ('conversation_id,session_id,connection_id:None,' not in compact(scope)
            or 'operation_id:cancel_operation.to_owned()' not in compact(scope)):
        yield 'ALIGN-001', 'A cancellation needs an independent operation ID, the target CID and SID, and no connection ID.'
    actual = dict(re.findall(r'"(\w+)"\s*:\s*([\w.]+)', result))
    expected = dict(target_operation_id='target_operation', state_at_decision='state', disposition='disposition')
    if set(expected)!=required:
        raise ValueError('Review SDK decision receipt fields')
    if actual!=expected:
        yield 'ALIGN-001', 'Shared offer, control or replacement decision fields differ from the SDK decoder.'



if __name__=='__main__':
    try:
        issues = list(checks())
    except (ValueError, KeyError, StopIteration) as error:
        print('Probe requires review.', error)
        raise SystemExit(2) from error
    for code, issue in issues:
        print(code, issue)
    print(f'{len(issues)} discrepancies across {len(set(k for k,_ in issues))} findings. Source and schema probes only.')
    raise SystemExit(int(bool(issues)))
