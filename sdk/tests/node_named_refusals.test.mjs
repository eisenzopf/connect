// A refusal of a named helper line (the application functions) may name only
// the request that was sent. A stand-in helper answers what the test tells it.
import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, writeFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {NodeClient, NodeSdkError} from '../typescript/dist/index.js';

const opts = {timeoutMs: 3000};
const refusal = (operationId, conversationId) => ({kind: 'conflict', certainty: 'refused',
  operation: operationId === null ? null : {operationId, command: 'availability_set', scope: {conversationId, sessionId: null, connectionId: null}},
  problem: {code: 409, category: 'conflict', reason: 'operation_conflict'}, observation: null});
async function answered(t, error) {
  const directory = await mkdtemp(join(tmpdir(), 'named-'));
  t.after(() => rm(directory, {recursive: true, force: true}));
  const executable = join(directory, 'connect.mjs');
  await writeFile(executable, `#!/usr/bin/env node
import {createInterface} from 'node:readline';
createInterface({input: process.stdin}).on('line', line => {
  const request = JSON.parse(line);
  process.stdout.write(JSON.stringify({phase: 'request', profile: 'connect-sdk-helper/4', id: request.id, result: {Err: ${JSON.stringify(error)}}}) + '\\n');
});
`, {mode: 0o700});
  await writeFile(join(directory, 'config.toml'), '', {mode: 0o600});
  const client = new NodeClient({config: join(directory, 'config.toml'), executable});
  t.after(() => client.close(opts).catch(() => {}));
  return client;
}
const is = (kind, certainty) => e => {assert.ok(e instanceof NodeSdkError, String(e)); assert.deepEqual([e.kind, e.certainty], [kind, certainty]); return true;};

test('node_named_refusal_of_the_sent_operation_is_reported', async t => {
  const client = await answered(t, refusal('mine', null));
  await assert.rejects(client.availability.set({state: 'available', expiresAt: 4102444800}, {...opts, operationId: 'mine'}), e => {
    is('conflict', 'refused')(e);
    assert.equal(e.operation.operationId, 'mine');
    return true;
  });
});
test('node_named_refusal_that_names_another_operation_is_a_broken_answer', async t => {
  const client = await answered(t, refusal('somebody-elses', null));
  await assert.rejects(client.availability.set({state: 'available', expiresAt: 4102444800}, {...opts, operationId: 'mine'}), e => e instanceof NodeSdkError && e.kind !== 'conflict' && e.operation?.operationId !== 'somebody-elses');
});
test('node_named_refusal_that_names_another_conversation_is_a_broken_answer', async t => {
  const client = await answered(t, refusal('mine', 'another-room'));
  await assert.rejects(client.conversations.byId('my-room').receiptPreferences.set({delivery: true, read: true}, {...opts, operationId: 'mine'}), e => e instanceof NodeSdkError && e.kind !== 'conflict');
});
test('node_named_refusal_of_a_read_carries_no_operation', async t => {
  const client = await answered(t, refusal('invented', null));
  await assert.rejects(client.availability.get('somebody', opts), e => e instanceof NodeSdkError && e.kind !== 'conflict');
});

// A membership change names its id as operation_id, a task command carries
// it inside its request: their refusals are their own too.
test('node_named_refusal_of_a_membership_change_is_reported', async t => {
  const client = await answered(t, {...refusal('mine', 'my-room'), kind: 'authentication', problem: {code: 403, category: 'auth', reason: 'forbidden'}});
  const error = await client.conversations.byId('my-room').membership.invite({identityId: 'somebody', kind: 'human', role: 'member', expiresAt: 4102444800}, 1, {...opts, operationId: 'mine'}).catch(error => error);
  is('authentication', 'refused')(error);
  assert.equal(error.operation.operationId, 'mine');
});
test('node_named_refusal_of_a_task_command_is_reported', async t => {
  const client = await answered(t, {...refusal('mine', null), kind: 'authentication', problem: {code: 403, category: 'auth', reason: 'forbidden'}});
  const error = await client.tasks.command({action: 'cancel', request_id: 'mine', task_id: 'tsk_1'}, opts).catch(error => error);
  is('authentication', 'refused')(error);
  assert.equal(error.operation.operationId, 'mine');
});
