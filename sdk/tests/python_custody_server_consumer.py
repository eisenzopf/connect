"""Installed public Python controls for a telephone call that the server lost in
a restart: the evidence form, an early release, and the release itself."""
import asyncio
import json
import os
from pathlib import Path
import sys
import traceback

import connect_sdk
from connect_sdk import Client, MutationOptions, OperationId, RequestOptions, SdkError

spec = json.loads(Path(sys.argv[1]).read_text())
detail = spec['detail']
assert Path(connect_sdk.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
assert 'PYTHONPATH' not in os.environ
options = RequestOptions(4000)
clients = []
checkpoint = spec['mode']


def emit(value):
    print(json.dumps(value, separators=(',', ':')), flush=True)


def opened():
    clients.append(Client(spec['config']))
    return clients[-1]


def mutation(name):
    return MutationOptions(OperationId(detail[name]), options)


async def refused(work):
    try:
        await (await work).wait(options)
    except SdkError as error:
        return {'kind': error.kind, 'certainty': error.certainty, 'code': error.problem.code if error.problem else None}
    raise AssertionError('accepted')


def joined():
    pids = [int(line) for line in Path(spec['pid_file']).read_text().splitlines()]
    for pid in pids:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            continue
        raise AssertionError('helper still exists')
    return len(pids)


async def run():
    global checkpoint
    client = opened()
    operation = client.operations.restore(detail['reference'], client.operation_kinds.connection_offer)
    before = await operation.status(options)

    def release(name):
        return operation.release_lost_call(before.revision, detail['attestation'], mutation(name))

    if spec['mode'] == 'custody':
        evidence = await refused(operation.reconcile('completed', detail['evidence_id'], mutation('evidence_operation')))
        early = await refused(release('early_operation'))
        emit({'phase': 'held', 'state': before.state, 'custody': before.custody, 'revision': before.revision,
              'record_id': before.record_id, 'evidence': evidence, 'early': early})
    else:
        assert spec['mode'] == 'release'
        decision = await release('release_operation')
        completion = await decision.wait(options)
        value = completion.value
        after = await operation.status(options)
        again = await refused(release('repeat_operation'))
        fresh = opened()
        replay = await fresh.operations.restore(decision.reference_json(), fresh.operation_kinds.operation_reconcile).wait(options)
        assert replay.snapshot.record_id == completion.snapshot.record_id
        assert replay.value.evidence_id == value.evidence_id
        await fresh.close(options)
        emit({'phase': 'released', 'target': value.target, 'observed_state': value.observed_state,
              'disposition': value.disposition, 'evidence': 'string' if isinstance(value.evidence_id, str) else 'none',
              'state': after.state, 'custody': after.custody, 'record_id': after.record_id, 'again': again})
    line = await asyncio.to_thread(sys.stdin.readline)
    checkpoint = json.loads(line)['action']
    assert checkpoint == 'close'
    for active in clients:
        await active.close(options)
    emit({'phase': 'closed', 'mode': spec['mode'], 'helpers_joined': joined()})


async def main():
    try:
        await run()
        return 0
    except BaseException as error:
        frames = traceback.extract_tb(error.__traceback__)
        own = [frame.lineno for frame in frames if frame.filename.endswith('custody-consume.py')]
        emit({'phase': 'failed', 'checkpoint': checkpoint, 'kind': getattr(error, 'kind', type(error).__name__),
              'certainty': getattr(error, 'certainty', None), 'line': own[-1] if own else None})
        return 1
    finally:
        for active in clients:
            await active.close(options)


sys.exit(asyncio.run(main()))
