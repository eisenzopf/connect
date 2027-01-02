"""Installed Python package: the named functions for the server's HTTP operations.

The server test decides what is called and judges every answer. This program
only spells each call as an application would and reports what came back.
"""
import asyncio
import base64
from collections.abc import Mapping
import importlib.metadata
import json
import os
from pathlib import Path
import sys
import traceback

import connect_sdk
from connect_sdk import AdministrativeClient, Client, Enrollment, MutationOptions, RequestOptions, SdkError
from connect_sdk.sdk_application import RecordingReference

spec = json.loads(Path(sys.argv[1]).read_text())
assert Path.cwd().resolve() == Path(spec['project']).resolve()
assert Path(connect_sdk.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
assert importlib.metadata.version('rudeless-connect') == '0.1.1'
assert 'PYTHONPATH' not in os.environ


# References to recordings stay in this process, as they stay with an
# application: the test names one by its number.
REFERENCES = []


def plain(value):
    if isinstance(value, RecordingReference):
        REFERENCES.append(value)
        return {'reference_number': len(REFERENCES) - 1, 'shown': repr(value) + str(value)}
    if isinstance(value, Mapping):
        return {k: plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    if isinstance(value, (bytes, bytearray)):
        return {'bytes': base64.b64encode(bytes(value)).decode('ascii')}
    return value


def emit(value):
    print(json.dumps(plain(value), separators=(',', ':')), flush=True)


def reading(a):
    # 'no_options' is wrong input for a call that takes nothing else.
    return None if a.get('no_options') else RequestOptions(a.get('timeout_ms', 8000))


def changing(a):
    return MutationOptions(a['operation_id'], RequestOptions(a.get('timeout_ms', 8000)), a.get('extensions'))


def data(a):
    return base64.b64decode(a['data']) if isinstance(a.get('data'), str) else a.get('data')


def room(client, a):
    return client.conversations.by_id(a['conversation_id'])


def session(client, a):
    return room(client, a).sessions.by_id(a['session_id'])


# One line for each function, spelled as METHODS.md names it.
CALLS = {
    'Conversation.files.download': lambda c, a: room(c, a).files.download(a['file_id'], a['offset'], a['limit'], reading(a)),
    'Conversation.files.upload': lambda c, a: room(c, a).files.upload(a['file_id'], a['offset'], data(a), changing(a)),
    'Conversation.files.download_by_link': lambda c, a: room(c, a).files.download_by_link(a['link'], a['offset'], a['limit'], reading(a)),
    'Conversation.files.upload_by_link': lambda c, a: room(c, a).files.upload_by_link(a['link'], a['offset'], data(a), changing(a)),
    'Conversation.files.begin': lambda c, a: room(c, a).files.begin(a['input'], changing(a)),
    'Conversation.files.append': lambda c, a: room(c, a).files.append(a['file_id'], a['offset'], data(a), changing(a)),
    'Conversation.files.finish': lambda c, a: room(c, a).files.finish(a['file_id'], changing(a)),
    'Conversation.files.read': lambda c, a: room(c, a).files.read(a['file_id'], a['offset'], a['limit'], reading(a)),
    'Conversation.files.inspect': lambda c, a: room(c, a).files.inspect(a['file_id'], reading(a)),
    'Conversation.files.issue_upload_link': lambda c, a: room(c, a).files.issue_upload_link(a['file_id'], a['expires_in'], reading(a)),
    'Conversation.files.issue_download_link': lambda c, a: room(c, a).files.issue_download_link(a['file_id'], a['message_id'], a['expires_in'], reading(a)),
    'Conversation.files.read_by_link': lambda c, a: room(c, a).files.read_by_link(a['file_id'], a['link'], a['offset'], a['limit'], reading(a)),
    'Conversation.files.append_by_link': lambda c, a: room(c, a).files.append_by_link(a['file_id'], a['link'], a['offset'], data(a), changing(a)),
    'Conversation.files.delete': lambda c, a: room(c, a).files.delete(a['file_id'], changing(a)),
    'Client.contacts.start_pairing': lambda c, a: c.contacts.start_pairing(a['peer_identity_id'], a['expires_at'], changing(a)),
    'Client.contacts.complete_pairing': lambda c, a: c.contacts.complete_pairing(a['pairing_id'], a['challenge'], changing(a)),
    'Client.contacts.revoke_pairing': lambda c, a: c.contacts.revoke_pairing(a['pairing_id'], changing(a)),
    'Client.contacts.state': lambda c, a: c.contacts.state(a['peer_identity_id'], reading(a)),
    'Client.tasks.command': lambda c, a: c.tasks.command(a['command'], reading(a)),
    'Conversation.context.deliveries': lambda c, a: room(c, a).context.deliveries(a['input'], reading(a)),
    'Conversation.context.view': lambda c, a: room(c, a).context.view(a['limit'], reading(a)),
    'Client.inbox.read': lambda c, a: c.inbox.read(a['input'], reading(a)),
    'Client.availability.set': lambda c, a: c.availability.set(a['input'], changing(a)),
    'Client.availability.get': lambda c, a: c.availability.get(a['identity_id'], reading(a)),
    'Session.observations': lambda c, a: session(c, a).observations(a['query'], reading(a)),
    'Participant.route': lambda c, a: room(c, a).participants.by_id(a['participant_id']).route(a['input'], reading(a)),
    'Client.resolve': lambda c, a: c.resolve(a['address'], reading(a)),
    'Client.capabilities_of': lambda c, a: c.capabilities_of(a['address'], a.get('conversation_id'), reading(a)),
    'Client.browser_binding': lambda c, a: c.browser_binding(a['input'], reading(a)),
    'Client.health': lambda c, a: c.health(reading(a)),
    'Conversation.provider_status': lambda c, a: room(c, a).provider_status(reading(a)),
    'Conversation.membership.invite': lambda c, a: room(c, a).membership.invite(a['input'], a['expected_revision'], changing(a)),
    'Conversation.membership.join': lambda c, a: room(c, a).membership.join(a['invitation_id'], a['expected_revision'], changing(a)),
    'Conversation.membership.decline': lambda c, a: room(c, a).membership.decline(a['invitation_id'], a['expected_revision'], changing(a)),
    'Conversation.membership.cancel_invitation': lambda c, a: room(c, a).membership.cancel_invitation(a['invitation_id'], a['expected_revision'], changing(a)),
    'Conversation.membership.leave': lambda c, a: room(c, a).membership.leave(a['expected_revision'], changing(a)),
    'Conversation.membership.share_history': lambda c, a: room(c, a).membership.share_history(a['input'], a['expected_revision'], changing(a)),
    'Conversation.membership.revoke_history_share': lambda c, a: room(c, a).membership.revoke_history_share(a['sharing_id'], a['expected_revision'], changing(a)),
    'Conversation.membership.snapshot': lambda c, a: room(c, a).membership.snapshot(reading(a)),
    'Client.membership_invitations': lambda c, a: c.membership_invitations(a['input'], reading(a)),
    'Conversation.report_delivered': lambda c, a: room(c, a).report_delivered(a['message_id'], changing(a)),
    'Conversation.receipt_preferences.get': lambda c, a: room(c, a).receipt_preferences.get(reading(a)),
    'Conversation.receipt_preferences.set': lambda c, a: room(c, a).receipt_preferences.set(a['input'], changing(a)),
    'Conversation.calls.status': lambda c, a: room(c, a).calls.status(a['call_id'], reading(a)),
    'Conversation.calls.release': lambda c, a: room(c, a).calls.release(a['call_id'], a['release'], changing(a)),
    'Conversation.phone_legs.status': lambda c, a: room(c, a).phone_legs.status(a['sip_leg_id'], reading(a)),
    'Conversation.phone_legs.release': lambda c, a: room(c, a).phone_legs.release(a['sip_leg_id'], a['release'], changing(a)),
    'Client.conversations.list': lambda c, a: c.conversations.list(a['query'], reading(a)),
    'Client.tasks.issue_access': lambda c, a: c.tasks.issue_access(a['input'], changing(a)),
    'Client.tasks.revoke_access': lambda c, a: c.tasks.revoke_access(a['input'], changing(a)),
    'Client.discover_transports': lambda c, a: c.discover_transports(reading(a)),
    'Session.recordings.fetch': lambda c, a: session(c, a).recordings.fetch(a['selector'], reading(a)),
    'Client.records.download': lambda c, a: c.records.download(
        REFERENCES[a['reference_number']] if 'reference_number' in a else a.get('reference'), reading(a)),
    'AdministrativeClient.credentials.issue': lambda c, a: c.credentials.issue(a['input'], changing(a)),
    'AdministrativeClient.enrollments.approve': lambda c, a: c.enrollments.approve(a['input'], changing(a)),
    'AdministrativeClient.enrollments.revoke': lambda c, a: c.enrollments.revoke(a['enrollment_id'], changing(a)),
    'AdministrativeClient.incoming_contacts.list': lambda c, a: c.incoming_contacts.list(a['input'], reading(a)),
    'AdministrativeClient.incoming_contacts.get': lambda c, a: c.incoming_contacts.get(a['input'], reading(a)),
    'AdministrativeClient.incoming_contacts.resolve': lambda c, a: c.incoming_contacts.resolve(a['input'], changing(a)),
    'AdministrativeClient.incoming_contacts.reject': lambda c, a: c.incoming_contacts.reject(a['input'], changing(a)),
    'AdministrativeClient.delegations.issue': lambda c, a: c.delegations.issue(a['input'], changing(a)),
    'AdministrativeClient.records.redact': lambda c, a: c.records.redact(a['record_id'], a['input'], changing(a)),
    'AdministrativeClient.records.delete': lambda c, a: c.records.delete(a['record_id'], a['input'], changing(a)),
    # No client exists at a claim: the function stands alone.
    'Enrollment.claim': lambda c, a: Enrollment(a['endpoint'], a.get('trust'), a.get('executable', spec['executable'])).claim(
        a['enrollment_id'], a['input'], reading(a)),
}


async def run():
    reader = asyncio.StreamReader(limit=4 * 1024 * 1024)
    protocol = asyncio.StreamReaderProtocol(reader)
    await asyncio.get_running_loop().connect_read_pipe(lambda: protocol, sys.stdin)
    clients = {}
    try:
        emit({'phase': 'ready', 'functions': sorted(CALLS)})
        while True:
            line = await asyncio.wait_for(reader.readline(), 120)
            assert line
            request = json.loads(line)
            if request['action'] == 'close':
                break
            who = request['as']
            if request['action'] == 'forget':
                # A client whose sign-in the test revoked cannot say goodbye.
                try:
                    await clients.pop(who).close(RequestOptions(5000))
                except SdkError:
                    pass
                emit({'phase': 'forgotten'})
                continue
            if who not in clients and request.get('function') != 'Enrollment.claim':
                # An administrator signs in with the administrative client.
                kind = AdministrativeClient if who in spec.get('administrators', ()) else Client
                clients[who] = kind(spec['clients'][who], spec['executable'])
            try:
                if request['action'] == 'helper-line':
                    # A request the package's own functions never write, put on
                    # the helper's line as it is, to show what the helper does with it.
                    emit({'phase': 'answer', 'ok': await clients[who]._helper.request(
                        request['line'], RequestOptions(8000), lambda value: value, None, False)})
                    continue
                result = await CALLS[request['function']](clients.get(who), request['arguments'])
                # 'shown' is what a log line or a print of the result would hold.
                emit({'phase': 'answer', 'ok': result, 'shown': repr(result) + ' ' + str(result) + ' ' + format(result)
                      if request.get('show') else None})
            except SdkError as error:
                problem = error.problem
                emit({'phase': 'answer', 'error': {
                    'kind': error.kind, 'certainty': error.certainty,
                    'operation': None if error.operation is None else {
                        'id': error.operation.operation_id, 'command': error.operation.command,
                        'conversation_id': error.operation.scope.conversation_id},
                    'problem': None if problem is None else {'code': problem.code, 'category': problem.category, 'reason': problem.reason},
                    'text': str(error) + ' ' + repr(error)}})
    finally:
        for client in clients.values():
            await client.close(RequestOptions(5000))
    emit({'phase': 'closed', 'clients': len(clients)})


try:
    asyncio.run(run())
except BaseException:
    emit({'phase': 'failed', 'trace': traceback.format_exc()})
    raise
