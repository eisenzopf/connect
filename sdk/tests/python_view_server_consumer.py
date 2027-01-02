"""Installed public Python controls for one participant's own view of a
Conversation, and for the finite catch-up after a saved cursor."""
import asyncio
import json
import os
from pathlib import Path
import sys
import traceback

import connect_sdk
from connect_sdk import Client, ConversationId, RequestOptions, SdkError

spec = json.loads(Path(sys.argv[1]).read_text())
cid = spec['detail']['cid']
assert Path(connect_sdk.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
assert 'PYTHONPATH' not in os.environ
options = RequestOptions(4000)
client = Client(spec['config'])
checkpoint = 'view'
cursor = None
validations = 0


def emit(value):
    print(json.dumps(value, separators=(',', ':')), flush=True)


def validate(envelope):
    # Every accepted validation runs one short helper process of its own.
    global validations
    checked = client.raw.validate(envelope)
    validations += 1
    return checked


async def exchange(kind, payload, operation=None):
    envelope = {'v': 2, 'id': 'view-attempt', 'ts': '2026-01-01T00:00:00Z', 'type': kind, 'cid': cid, 'payload': payload}
    if operation:
        envelope['operation_id'] = operation
    return [frame.to_json() for frame in await client.raw.request(validate(envelope), options)]


async def replay():
    return await exchange('conversation.subscribe', {'after': cursor, 'live': False, 'limit': 100})


async def view():
    global cursor
    frames = await exchange('conversation.get', {'limit': 100})
    payload = next(frame['payload'] for frame in frames if frame['type'] == 'conversation.snapshot')
    assert payload['has_more'] is False
    cursor = payload['cursor']
    return {'connections': sorted(item['data']['connection_id'] for item in payload['items'] if item['kind'] == 'connection')}


async def catch_up():
    frames = await replay()
    details = frames[-1]['payload']['details']
    facts = [frame['payload'] for frame in frames if frame['type'] == 'conversation.event']
    assert [details['live'], details['has_more'], details['resync_required']] == [False, False, False]
    # The typed events resume from the same cursor and tell the same facts.
    typed = []
    async with client.conversations.by_id(ConversationId(cid)).events(connect_sdk.Cursor(cursor), options) as events:
        while len(typed) < len(facts):
            typed.append((await events.next()).event_id)
    assert typed == [fact['event_id'] for fact in facts]
    return {'messages': [fact['data']['data']['data']['id'] for fact in facts if fact['data']['data']['kind'] == 'message']}


def version(v):
    # Only connect/2 envelopes leave this process.
    try:
        validate({'v': v, 'id': 'other-version', 'ts': '2026-01-01T00:00:00Z', 'type': 'conversation.get',
                  'cid': cid, 'payload': {'limit': 1}})
    except SdkError as error:
        return [v, error.kind, error.certainty]
    return [v]


async def step(action, detail):
    if action == 'say':
        assert (await exchange('message.send', detail['payload'], detail['operation_id']))[-1]['type'] == 'ack'
        return {}
    if action == 'catch-up':
        return await catch_up()
    if action == 'versions':
        return {'refused': [version(v) for v in detail['versions']]}
    assert action == 'cut-off'
    try:
        await replay()
    except SdkError as error:
        assert error.certainty in ('refused', 'read-only')
        return {'refused': True}
    raise AssertionError('Revoked catch-up accepted')


async def joined():
    await client.close(options)
    pids = [int(line) for line in Path(spec['pid_file']).read_text().splitlines()]
    for pid in pids:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            continue
        raise AssertionError('helper still exists')
    return len(pids) - validations


async def run():
    global checkpoint
    emit({'phase': 'view', **await view()})
    while True:
        detail = json.loads(await asyncio.to_thread(sys.stdin.readline))
        checkpoint = detail.pop('action')
        if checkpoint == 'close':
            emit({'phase': 'closed', 'mode': spec['mode'], 'helpers_joined': await joined()})
            return
        emit({'phase': checkpoint, **await step(checkpoint, detail)})


async def main():
    try:
        await run()
        return 0
    except BaseException as error:
        frames = traceback.extract_tb(error.__traceback__)
        own = [frame.lineno for frame in frames if frame.filename.endswith('view-consume.py')]
        emit({'phase': 'failed', 'checkpoint': checkpoint, 'kind': getattr(error, 'kind', type(error).__name__),
              'certainty': getattr(error, 'certainty', None), 'line': own[-1] if own else None})
        return 1
    finally:
        await client.close(options)


sys.exit(asyncio.run(main()))
