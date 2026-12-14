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

    event = load('contracts/openapi-events.json')['components']['schemas']['SessionParticipantLeft']
    reasons = Validator(event['properties']['reason'])
    lifecycle = SERVICE / 'session_runtime/membership_journal/delivery/lifecycle/reconcile.rs'
    reason = extract(r'SessionParticipantLeft\s*\{[^}]*?fact_id:.*?reason:\s*"([^"]+)"', lifecycle)
    if not reasons.is_valid('explicit-leave'):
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
    control = extract(r'reply.result = Some\(if control\s*\{.*?json!\(\{(.*?)\}\)', offer)
    def fields(s):
        return set(re.findall(r'"(\w+)"\s*:', s))
    if not required <= fields(control):
        raise ValueError('The control branch no longer provides the expected fields')
    for kind, result in [
        ('offer', extract(r'reply.result = Some\(if control.*?\} else \{.*?json!\(\{(.*?)\}\)', offer)),
        ('replacement', extract(r'fn cancel_reply\(.*?result:\s*Some\(serde_json::json!\(\{(.*?)\}\)', replace)),
    ]:
        missing = required - fields(result)
        if missing:
            yield 'ALIGN-001', f'{kind} cancellation reply lacks {", ".join(sorted(missing))}.'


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
