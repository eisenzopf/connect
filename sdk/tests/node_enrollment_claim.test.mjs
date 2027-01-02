// The Node claim keeps a credential only when it names the claim's own
// enrollment, device and key. The command it starts does not compare, so a
// stand-in command answers here with exactly the line the real one prints.
import test from 'node:test';
import assert from 'node:assert/strict';
import {mkdtemp, writeFile, chmod, readFile, rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {NodeEnrollment, NodeSdkError} from '../typescript/dist/index.js';

const secret = 'ab'.repeat(32);
const claim = () => ({
  operation_id: 'claim-operation', enrollment_id: 'enrollment-1', identity_id: 'person-1',
  device_id: 'device-1', endpoint_id: 'endpoint-1', key_id: 'key-1', transport: 'websocket',
  browser_origin: null, challenge: 'challenge', signature: 'signature',
});
const answer = change => {
  const c = claim();
  const value = {
    enrollment_id: c.enrollment_id, endpoint_id: c.endpoint_id, device_id: c.device_id, key_id: c.key_id,
    transport: c.transport, browser_origin: null,
    credential: {operation_id: c.operation_id, identity_id: c.identity_id, credential: secret},
  };
  change?.(value);
  return value;
};
// A command that records its input and prints one answer line.
const command = async (result, error) => {
  const directory = await mkdtemp(join(tmpdir(), 'claim-'));
  const path = join(directory, 'connect');
  await writeFile(path, `#!/usr/bin/env node
const fs = require('node:fs');
fs.writeFileSync(${JSON.stringify(join(directory, 'arguments'))}, JSON.stringify(process.argv.slice(2)));
fs.writeFileSync(${JSON.stringify(join(directory, 'input'))}, fs.readFileSync(0));
process.stdout.write(${JSON.stringify(JSON.stringify(error ? {profile: 'connect-sdk-enrollment-claim/1', error} : {profile: 'connect-sdk-enrollment-claim/1', result}))});
`);
  await chmod(path, 0o700);
  return {directory, path};
};
const enrollment = path => new NodeEnrollment({endpoint: 'https://connect.invalid:8443', executable: path});
const options = {timeoutMs: 5000};

test('node_enrollment_claim_keeps_the_credential_of_its_own_claim', async t => {
  const {directory, path} = await command(answer());
  t.after(() => rm(directory, {recursive: true, force: true}));
  const kept = await enrollment(path).claim('enrollment-1', claim(), options);
  assert.deepEqual(JSON.parse(JSON.stringify(kept)), answer());
  assert.deepEqual(JSON.parse(await readFile(join(directory, 'arguments'), 'utf8')), ['sdk-enrollment-claim']);
  assert.deepEqual(JSON.parse(await readFile(join(directory, 'input'), 'utf8')), {
    endpoint: 'https://connect.invalid:8443', trust: null, enrollment_id: 'enrollment-1', body: claim(), timeout_ms: 5000,
  });
});

for (const [name, change] of [
  ['another_enrollment', v => {v.enrollment_id = 'enrollment-2';}],
  ['another_device', v => {v.device_id = 'device-2';}],
  ['another_key', v => {v.key_id = 'key-2';}],
  ['another_endpoint', v => {v.endpoint_id = 'endpoint-2';}],
  ['another_transport', v => {v.transport = 'webtransport';}],
  ['a_browser_origin', v => {v.browser_origin = 'https://other.invalid';}],
  ['another_person', v => {v.credential.identity_id = 'person-2';}],
  ['another_operation', v => {v.credential.operation_id = 'other-operation';}],
  ['no_credential', v => {delete v.credential;}],
])
  test(`node_enrollment_claim_throws_away_a_credential_for_${name}`, async t => {
    const {directory, path} = await command(answer(change));
    t.after(() => rm(directory, {recursive: true, force: true}));
    await assert.rejects(
      async () => enrollment(path).claim('enrollment-1', claim(), options),
      e => {
        assert.ok(e instanceof NodeSdkError);
        assert.equal(e.kind, 'protocol');
        // The claim was sent: only a new approval can tell what happened.
        assert.equal(e.certainty, 'uncertain');
        // Nothing of the thrown-away answer travels with the error.
        assert.ok(!JSON.stringify([e.message, e.problem ?? null, e.operation ?? null, {...e}]).includes(secret));
        return true;
      },
    );
  });

test('node_enrollment_claim_refuses_a_claim_for_another_enrollment_before_sending', async t => {
  const {directory, path} = await command(answer());
  t.after(() => rm(directory, {recursive: true, force: true}));
  await assert.rejects(
    async () => enrollment(path).claim('enrollment-2', claim(), options),
    e => e instanceof NodeSdkError && e.certainty === 'not-submitted',
  );
  await assert.rejects(readFile(join(directory, 'input')), {code: 'ENOENT'});
});

// A claim that lacks what the answer is compared with never leaves.
for (const [name, change] of [
  ['without_a_device', c => {delete c.device_id;}],
  ['with_a_key_that_is_no_text', c => {c.key_id = 7;}],
  ['with_an_empty_operation', c => {c.operation_id = '';}],
  ['with_a_browser_origin_that_is_no_text', c => {c.browser_origin = 7;}],
])
  test(`node_enrollment_claim_is_not_sent_${name}`, async t => {
    const {directory, path} = await command(answer());
    t.after(() => rm(directory, {recursive: true, force: true}));
    const wrong = claim();
    change(wrong);
    await assert.rejects(async () => enrollment(path).claim('enrollment-1', wrong, options), e => e instanceof NodeSdkError && e.kind === 'validation' && e.certainty === 'not-submitted');
    await assert.rejects(readFile(join(directory, 'input')), {code: 'ENOENT'});
  });

const refusal = change => {
  const error = {kind: 'authentication', certainty: 'refused', operation: {operationId: 'claim-operation', command: 'enrollment.claim', scope: {conversationId: null, sessionId: null, connectionId: null}},
    problem: {code: 403, category: 'auth', reason: 'forbidden'}, observation: null};
  change?.(error);
  return error;
};
test('node_enrollment_claim_reports_the_refusal_of_its_own_claim', async t => {
  const {directory, path} = await command(undefined, refusal());
  t.after(() => rm(directory, {recursive: true, force: true}));
  await assert.rejects(async () => enrollment(path).claim('enrollment-1', claim(), options), e => {
    assert.ok(e instanceof NodeSdkError);
    assert.deepEqual([e.kind, e.certainty, e.operation.operationId, e.operation.command, JSON.parse(JSON.stringify(e.problem))],
      ['authentication', 'refused', 'claim-operation', 'enrollment.claim', {code: 403, category: 'auth', reason: 'forbidden'}]);
    return true;
  });
});
// What the command says of an error is taken only in the known words.
for (const [name, change] of [
  ['an_unknown_kind', e => {e.kind = 'recorded';}],
  ['an_unknown_certainty', e => {e.certainty = 'recorded';}],
  ['another_operation', e => {e.operation.operationId = 'other-operation';}],
  ['another_command', e => {e.operation.command = 'credential.issue';}],
  ['a_problem_that_is_no_problem', e => {e.problem = {code: '403', category: 'auth', reason: 'forbidden'};}],
  ['an_observation', e => {e.observation = {seen: true};}],
])
  test(`node_enrollment_claim_reads_an_error_with_${name}_as_a_broken_answer`, async t => {
    const {directory, path} = await command(undefined, refusal(change));
    t.after(() => rm(directory, {recursive: true, force: true}));
    await assert.rejects(async () => enrollment(path).claim('enrollment-1', claim(), options), e => e instanceof NodeSdkError && e.kind === 'protocol' && e.certainty === 'uncertain');
  });
