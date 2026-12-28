// Installed public Node controls for one participant's own view of a
// Conversation, and for the finite catch-up after a saved cursor.
import assert from 'node:assert/strict';
import {readFile, realpath} from 'node:fs/promises';
import {createInterface} from 'node:readline';
import {fileURLToPath} from 'node:url';
import {NodeClient, NodeSdkError} from '@rudeless/connect';

const spec = JSON.parse(await readFile(process.argv[2], 'utf8')), {cid} = spec.detail;
assert.ok((await realpath(fileURLToPath(import.meta.resolve('@rudeless/connect')))).startsWith(spec.project + '/node_modules/'));
const opts = {timeoutMs: 4000}, client = new NodeClient({config: spec.config, executable: spec.executable});
const emit = value => process.stdout.write(JSON.stringify(value) + '\n');
const lines = createInterface({input: process.stdin});
// Every accepted validation runs one short helper process of its own.
let validations = 0;
const validate = value => {const checked = client.raw.validate(value);validations++;return checked;};
const exchange = async (type, payload, operation) => (await client.raw.request(validate({
  v: 2, id: 'view-attempt', ts: '2026-01-01T00:00:00Z', type, cid, payload, ...(operation ? {operation_id: operation} : {}),
}), opts)).map(frame => frame.value);
let cursor;
const steps = {
  async view() {
    const {payload} = (await exchange('conversation.get', {limit: 100})).find(frame => frame.type === 'conversation.snapshot');
    assert.equal(payload.has_more, false);
    cursor = payload.cursor;
    return {connections: payload.items.filter(item => item.kind === 'connection').map(item => item.data.connection_id).sort()};
  },
  async say({payload, operation_id}) {
    assert.equal((await exchange('message.send', payload, operation_id)).at(-1).type, 'ack');
    return {};
  },
  async 'catch-up'() {
    const replay = await exchange('conversation.subscribe', {after: cursor, live: false, limit: 100});
    const {details} = replay.at(-1).payload, facts = replay.filter(frame => frame.type === 'conversation.event').map(frame => frame.payload);
    assert.deepEqual([details.live, details.has_more, details.resync_required], [false, false, false]);
    // The typed events resume from the same cursor and tell the same facts.
    const events = client.conversations.byId(cid).events({after: cursor}, opts), typed = [];
    while (typed.length < facts.length) typed.push((await events.next()).value.eventId);
    await events.close();
    assert.deepEqual(typed, facts.map(fact => fact.event_id));
    return {messages: facts.filter(fact => fact.data.data.kind === 'message').map(fact => fact.data.data.data.id)};
  },
  // Only connect/2 envelopes leave this process.
  async versions({versions}) {
    return {refused: versions.map(v => {
      try {validate({v, id: 'other-version', ts: '2026-01-01T00:00:00Z', type: 'conversation.get', cid, payload: {limit: 1}});}
      catch (error) {assert.ok(error instanceof NodeSdkError);return [v, error.kind, error.certainty];}
      return [v];
    })};
  },
  async 'cut-off'() {
    await assert.rejects(exchange('conversation.subscribe', {after: cursor, live: false, limit: 100}), error => {
      assert.ok(error instanceof NodeSdkError);assert.ok(['refused', 'read-only'].includes(error.certainty));return true;
    });
    return {refused: true};
  },
};
let checkpoint = 'view';
try {
  emit({phase: 'view', ...await steps.view()});
  for await (const line of lines) {
    assert.ok(line.length <= 4096);
    const {action, ...detail} = JSON.parse(line);checkpoint = action;
    if (action !== 'close') {emit({phase: action, ...await steps[action](detail)});continue;}
    await client.close(opts);
    const pids = (await readFile(spec.pid_file, 'utf8')).trim().split('\n').map(Number);
    for (const pid of pids) assert.throws(() => process.kill(pid, 0), error => error.code === 'ESRCH');
    emit({phase: 'closed', mode: spec.mode, helpers_joined: pids.length - validations});break;
  }
} catch (error) {
  emit({phase: 'failed', checkpoint, kind: error instanceof NodeSdkError ? error.kind : 'consumer-assertion',
    certainty: error instanceof NodeSdkError ? error.certainty : null, code: error?.problem?.code ?? null,
    at: /view-consume\.mjs:\d+:\d+/.exec(String(error?.stack))?.[0] ?? null});
  process.exitCode = 1;
} finally {
  await client.close(opts).catch(() => {process.exitCode = 1;});
  lines.close();
}
