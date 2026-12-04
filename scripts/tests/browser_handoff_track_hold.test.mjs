import assert from 'node:assert/strict';
import test from 'node:test';
import {candidateDecoderHold} from '../lib/browser_handoff_track_hold.mjs';
import {withholdFirstEncodedUnit} from '../lib/browser_handoff_track_hold_worker.mjs';

const unit = (type, timestamp) => ({type, timestamp, data: new Uint8Array([timestamp]).buffer});
const deferred = () => { let resolve; const promise = new Promise(r => { resolve = r; }); return {promise,resolve}; };
for (const track of ['audio', 'video']) {
    test('the held ' + track + ' unit reaches the decoder only after release', async () => {
        const intercepted = deferred(), release = deferred(), output = [], forwarded = [];
        const first = unit(track === 'video' ? 'key' : undefined, 12), next = unit('delta', 13);
        const frames = track === 'video' ? [unit('delta', 11), first, next] : [first, next];
        const readable = new ReadableStream({start(controller) {
            for (const frame of frames) controller.enqueue(frame);
            controller.close();
        }});
        const writable = new WritableStream({write(frame) { output.push(frame); }});
        const flow = withholdFirstEncodedUnit({options:{track}, readable, writable},
            intercepted.resolve, release.promise, value => forwarded.push(value));
        const held = await intercepted.promise;
        assert.equal(held.rtp_timestamp, first.timestamp);
        assert.equal(held.frame_type, track === 'video' ? 'key' : 'audio');
        assert.deepEqual(output, []);
        assert.deepEqual(forwarded, []);
        release.resolve();
        await flow;
        assert.deepEqual(forwarded, [held]);
        assert.equal(output[0], first);
        assert.equal(output[1], next);
        assert.equal(output.length, 2);
    });
}
test('a delta-only fresh video input never supplies a first keyframe', async () => {
    const readable = new ReadableStream({start(controller) {controller.enqueue(unit('delta', 5)); controller.close();}});
    await withholdFirstEncodedUnit({options:{track:'video'}, readable, writable:new WritableStream({write:assert.fail})},
        assert.fail, Promise.resolve(), assert.fail);
});
test('empty audio never counts as a usable held unit', async () => {
    const readable = new ReadableStream({start(c) {c.enqueue({timestamp:3, data:new ArrayBuffer(0)}); c.close();}});
    await assert.rejects(withholdFirstEncodedUnit({options:{track:'audio'}, readable, writable:new WritableStream({write:assert.fail})},
        assert.fail, Promise.resolve(), assert.fail), /empty encoded unit/);
});

for (const track of ['audio', 'video']) {
    test('the ' + track + ' proof rejects decoder output before release', async t => {
        let worker, checked = false;
        class FakeWorker {
            constructor() { worker = this; }
            postMessage() { assert.fail('fixture must not release a false precondition'); }
            terminate() {}
        }
        const originals = new Map(['Worker','RTCRtpScriptTransform'].map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]));
        t.after(() => {
            for (const [key, descriptor] of originals) {
                if (descriptor) Object.defineProperty(globalThis, key, descriptor); else delete globalThis[key];
            }
        });
        globalThis.Worker = FakeWorker;
        globalThis.RTCRtpScriptTransform = class {};
        const hold = candidateDecoderHold({track, remaining:() => 1000, target:() => 'original',
            operationId:'move', checkpoint:() => {checked = true;}});
        t.after(() => hold.close());
        const rows = [{type:'inbound-rtp', kind:'audio', mid:'0', totalSamplesReceived:1920, concealedSamples:0},
            {type:'inbound-rtp', kind:'video', mid:'1', framesDecoded:1}];
        const peer = {getStats:async () => rows};
        for (const [i,kind] of ['audio','video'].entries()) {
            hold.connect(peer, kind, {mid:String(i), receiver:{track:{id:kind,kind},transform:null}}, 'sendrecv');
        }
        worker.onmessage({data:{stage:'held', value:{track, rtp_timestamp:5, bytes:12, frame_type:track === 'video' ? 'key' : 'audio'}}});
        await assert.rejects(hold.failed, /no original encoded input/);
        assert.equal(checked, false);
    });
}

test('an early private Ready reaches the wire unchanged and a retry cannot erase the first failure', async t => {
    const originalWorker = Object.getOwnPropertyDescriptor(globalThis, 'Worker');
    let worker;
    globalThis.Worker = class {
        constructor() { worker = this; }
        terminate() {}
    };
    t.after(() => {
        if (originalWorker) Object.defineProperty(globalThis, 'Worker', originalWorker); else delete globalThis.Worker;
    });
    const hold = candidateDecoderHold({track:'video', remaining:() => 1000, target:() => 'candidate',
        operationId:'move', checkpoint:assert.fail});
    t.after(() => hold.close());
    const keys = await crypto.subtle.generateKey({name:'ECDSA',namedCurve:'P-256'}, true, ['sign','verify']);
    const actor = {signing:{jwk:await crypto.subtle.exportKey('jwk', keys.publicKey)}};
    const sent = [], wireResult = Symbol('send result'), url = 'wss://original.example.test/';
    class Socket extends EventTarget {
        constructor(url) { super(); this.url = url; }
        send(bytes) { sent.push(bytes); return wireResult; }
    }
    const Observed = await hold.signingSocket({Socket,url,actor,verify:assert.fail,enrollment:{signing:{key:keys.privateKey}}});
    const socket = new Observed(url);
    const early = '{ "type": "connection.offer", "operation_id": "move", "payload":{"replacement_preparation":{"profile":"connect-replacement-ready-v1"}} }';
    const retry = early + ' ';
    assert.equal(socket.send(early), wireResult);
    await assert.rejects(hold.failed, /signed private Ready before/);
    assert.equal(socket.send(retry), wireResult);
    // A later worker error must also preserve the first causal observation.
    worker.onerror({message:'later transport teardown'});
    assert.deepEqual(sent, [early,retry]);
    assert.equal(hold.observed().premature_ready_offers, 2);
    await assert.rejects(hold.proof(), /signed private Ready before/);
});
