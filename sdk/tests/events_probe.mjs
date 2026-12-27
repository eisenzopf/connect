import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {CanonicalHttpClient, HttpClient} from '../typescript/dist/index.js';

const v = JSON.parse(readFileSync(0, 'utf8'));
const canonical = new CanonicalHttpClient({endpoint: v.base, credential: v.token});
const options = {timeoutMs: 5000};
async function read(type, payload, expected) {
    const batch = await canonical.request(type, payload, {cid: v.cid}, options);
    assert.equal(batch.at(-1).type, 'ack');
    const matches = batch.filter(frame => frame.type === expected);
    assert.equal(matches.length, 1);
    assert.equal(matches[0].cid, v.cid);
    return matches[0].payload;
}

try {
    const snapshot = await read('conversation.get', {limit: 1}, 'conversation.snapshot');
    assert.equal(snapshot.has_more, true);
    let next = snapshot.next_page, count = snapshot.items.length;
    while (next) {
        const page = await read('conversation.get', {page: next, limit: 1}, 'conversation.snapshot');
        assert.equal(page.cursor, snapshot.cursor);
        count += page.items.length;
        next = page.next_page;
    }
    assert.ok(count >= 5);
    const event = await read('conversation.subscribe', {live: false, after: v.cursor, limit: 1}, 'conversation.event');
    assert.equal(event.data.data.data.id, v.message_id);
    assert.equal(event.revision, 1);
    assert.equal(event.data.operation_id, 'message');
} finally {
    await canonical.close(options);
}

const client = new HttpClient(v.base, v.token);
const own = await client.sessionObservations(v.cid, v.sid);
assert.equal(own.observations[0].observation_id, v.observation_id);
assert.equal(own.observations[0].source.correlation_id, own.routes[0].correlation_id);
assert.equal(own.routes[0].capabilities.speech, false);
const peer = await new HttpClient(v.base, v.foreign_token).sessionObservations(v.cid, v.sid);
assert.deepEqual(peer.observations, []);
assert.deepEqual(peer.routes, []);
assert.equal(client.publishSessionObservation, undefined);
console.log(JSON.stringify({passed: true}));
