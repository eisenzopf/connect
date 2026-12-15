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
    reason = extract(r'SessionParticipantLeft\s*\{[^}]*?fact_id:.*?reason:\s*"([^"]+)"', lifecycle)
    if reasons.is_valid('unrecognized-departure') or not all(reasons.is_valid(x) for x in
            ('explicit-leave','all-connections-ended','kicked','transferred-out')):
        raise ValueError('Recheck the departure control')
    if not reasons.is_valid(reason):
        yield 'ALIGN-042', f'Emitted departure reason {reason!r} is outside the event enum.'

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
    paths = [
        ('offer and control', extract(r'pub\(crate\) fn respond\(&self, claim:.*?(if let OperationAction::Cancel .*?)\n        \}\n        Ok\(record\)', offer),
         r'return crate::session_runtime::replace_submit::cancel_reply\(\s*operation_id,\s*&record,'),
        ('replacement', extract(r'pub\(super\) fn replace_operation\(.*?(Ok\(match cancel \{.*?)\n        \}\)', dispatch),
         r'Some\(cancel\) => submit::cancel_reply\(cancel, &record,'),
    ]
    for kind, caller, pattern in paths:
        if not re.search(pattern,caller) or '.result' in caller:
            raise ValueError('Review cancel decision routing for '+kind)
    result = extract(r'fn cancel_reply\(.*?result:\s*Some\(serde_json::json!\(\{(.*?)\}\)', replace)
    scope = extract(r'fn cancel_reply\(.*?OperationRecord \{(.*?)expected_revision:', replace)
    if 'connection_id: None' not in scope or any(f'{k}: target.{k}.clone()' not in scope for k in
                                                ('conversation_id','session_id')):
        yield 'ALIGN-001', 'A cancellation decision requires the target CID and SID without its connection ID.'
    actual = dict(re.findall(r'"(\w+)"\s*:\s*([\w.]+)', result))
    expected = dict(target_operation_id='target.operation_id', state_at_decision='target.state', disposition='disposition')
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
