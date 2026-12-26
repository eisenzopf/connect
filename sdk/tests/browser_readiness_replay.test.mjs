import assert from 'node:assert/strict';
import test from 'node:test';
import {readReadinessStatus, ReadinessReplay} from '../typescript/dist/browser_readiness_replay.js';

const lose = replay => {
    replay.sending();
    replay.uncertain();
};

test('one missed reply earns one replay and a later one needs a new notice', () => {
    const replay = new ReadinessReplay();
    assert.equal(replay.due, false);
    lose(replay);
    assert.equal(replay.due, true);
    lose(replay);
    assert.equal(replay.due, false);
    replay.noticed();
    assert.equal(replay.due, true);
    lose(replay);
    assert.equal(replay.due, false);
});

test('an answered observation is never replayed, whatever notices follow', () => {
    const replay = new ReadinessReplay();
    replay.sending();
    replay.settled();
    replay.noticed();
    assert.equal(replay.due, false);
});

test('an answer to a replay ends it, whatever notices follow', () => {
    const replay = new ReadinessReplay();
    lose(replay);
    replay.sending();
    replay.settled();
    replay.noticed();
    assert.equal(replay.due, false);
});

test('a refused right is read once, never read again', async () => {
    const refused = new Error('refused');
    let reads = 0;
    const read = async () => {
        reads++;
        throw refused;
    };
    await assert.rejects(readReadinessStatus(read, () => false), refused);
    assert.equal(reads, 1);
});

test('notices cannot extend one observation past eight sends', () => {
    const replay = new ReadinessReplay();
    let sends = 0;
    do {
        lose(replay);
        replay.noticed();
        sends++;
    } while (replay.due && sends < 20);
    assert.equal(sends, 8);
});
