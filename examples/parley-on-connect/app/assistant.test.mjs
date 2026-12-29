// The fixture models the public SDK's shape. Real sound and real authority are
// checked by scripts/check-reference-app-stages.mjs against an installed server.
import test from "node:test";
import assert from "node:assert/strict";
import { SimulatedAssistant, permittedMessages, outcomeText, unansweredText, INTERRUPTED } from "./assistant.mjs";
import { marker, rtp, unpack, decode } from "../fixtures/pcm.mjs";
const until = async (ready, message) => { for (let i = 0; i < 400; i++) { if (ready()) return; await new Promise(done => setTimeout(done, 5)); } assert.fail(message); };
function parked(signal) { return new Promise((_, reject) => { const stop = () => reject(Object.assign(Error(), { kind: "cancelled" }));
    if (signal.aborted) stop(); else signal.addEventListener("abort", stop, { once: true }); }); }
function fixture({ from = "p-owner", medium = "voice", selected = ["m-1"] } = {}) {
    const calls = [], sent = [], errors = [], state = { session: "inviting", ownerSound: false, wake: null, invitations: 1, readers: [], facts: 0 };
    const done = (name, value) => (input, options) => { calls.push({ name, input, operationId: options.operationId });
        return Promise.resolve({ wait: async () => ({ value }) }); };
    const media = { refresh: async () => ({ streams: [{ id: "a", medium: "audio", streamLocalId: 1, codec: { name: "g.711-mu", params: { payload_type: 0 } } }] }),
        streamById: () => ({ sendRtp: async packet => { sent.push(packet); },
            receivePacket: async options => { do { options.signal.throwIfAborted(); await new Promise(done => setTimeout(done, 5)); } while (!state.ownerSound);
                const packet = unpack(rtp(marker(300))); return { kind: "rtp", header: { payloadType: 0 }, payload: packet.payload }; } }) };
    const connection = { media, refresh: async () => ({ streamRevision: 4 }), streams: { subscribe: (input, options) => {
        state.ownerSound = true; return done("listen", {})(input, options); } } };
    const session = { id: "s-1", conversationId: "c-1", refresh: async () => ({ topologyRevision: 2, state: state.session }),
        cancelInvitation: done("give-up", {}), end: done("hung-up", {}), accept: done("accept", {}), reject: done("decline", {}), connections: { offer: done("offer", connection) } };
    const conversation = { id: "c-1", refresh: async () => ({ participants: [{ id: "p-owner", identityId: "i-owner", active: true },
        { id: "p-assistant", identityId: "i-assistant", active: true }, { id: "p-organizer", identityId: "i-organizer", active: true }] }),
        history: async () => ({ messages: [{ messageId: "m-1", payload: { content_type: "text/plain" } }, { messageId: "m-2", payload: { content_type: "text/plain" } }] }),
        send: done("send", {}), sessions: { byId: () => session },
        // Like the SDK's: once refused, a reader gives that answer for ever.
        events: ({ after }, options) => {
            let refused; const position = after ?? "cursor-0", reader = { after, closed: false }; state.readers.push(reader);
            const fact = () => new Promise((done, no) => {
                state.wake = event => done({ value: { sessionId: "s-1", cursor: "cursor-" + ++state.facts, ...event } });
                state.busy = () => no(refused = Object.assign(Error("busy"), { kind: "application", certainty: "read-only", problem: { code: 503 } }));
            });
            return { ready: async () => position, close: async () => { reader.closed = true; },
                next: () => refused ? Promise.reject(refused) : Promise.race([parked(options.signal), fact()]) };
        } };
    const createClient = () => ({ close: async () => calls.push({ name: "close" }), conversations: { byId: () => conversation },
        raw: { read: async envelope => envelope.type === "conversation.list" ? [{ value: { type: "ack", payload: { details: { page: { conversations: state.rooms ?? [], next_cursor: null } } } } }] : [{ value: { type: "conversation.snapshot", payload: { items: state.items ?? (state.ownerJoined ? [
            { kind: "connection", data: { session_id: "s-1", participant_id: "p-owner", connection_id: "k", state: "ready" } }] : []) } } }] },
        incomingInvitations: options => ({ close: async () => {}, next: () => state.invitations-- > 0 ?
            Promise.resolve({ value: { session, from, medium, capabilities: { audio: ["opus"] } } }) : parked(options.signal) }) });
    const assistant = new SimulatedAssistant({ createClient, createPacket: (sequence, bytes) => ({ sequence, bytes }), ownerIdentityId: "i-owner",
        identityId: "i-assistant", permittedContext: () => selected, line: "[SIMULATED Atlas] Hello", frequency: 500, onError: (error, context) => errors.push([error, context]) });
    return { assistant, calls, sent, errors, state };
}
test("one owner call is answered, heard and reported once with stable original IDs", async () => {
    const f = fixture(); f.assistant.start();
    try {
        await until(() => f.state.wake && f.sent.length > 3, "assistant speaking");
        assert.ok(!f.calls.some(call => call.name === "listen"), "nobody to hear yet");
        f.state.ownerJoined = true; f.state.wake();
        await until(() => f.calls.some(call => call.name === "listen"), "assistant listening");
        assert.deepEqual(f.calls.find(call => call.name === "listen").input.selectors.first, { participant: "p-owner", kinds: { first: "audio", rest: [] } });
        await new Promise(done => setTimeout(done, 60)); f.state.session = "ended"; f.state.wake();
        await until(() => f.calls.some(call => call.name === "send"), "outcome");
        assert.deepEqual(f.calls.map(call => call.name), ["accept", "offer", "listen", "send"]);
        assert.equal(new Set(f.calls.map(call => call.operationId)).size, 4);
        const { to, text } = f.calls.at(-1).input;
        assert.deepEqual(to, { first: "p-owner", rest: [] });
        assert.match(text, /^\[SIMULATED Atlas\] Hello\nYour microphone was heard for \d+\.\d s\./); assert.match(text, /It could use 1 of 1 shared messages/);
        assert.ok(f.sent.every((packet, index) => packet.sequence === index && unpack(packet.bytes).timestamp === index * 160));
        assert.ok(f.sent[0].bytes.subarray(12).some(byte => Math.abs(decode(byte)) > 500)); assert.deepEqual(f.errors, []);
    } finally { await f.assistant.close(); }
    assert.equal(f.calls.filter(call => call.name === "close").length, 2);
});
test("a refused journal reader is replaced behind the last fact and the call goes on", async () => {
    const f = fixture(); f.assistant.start();
    try {
        await until(() => f.state.wake && f.sent.length > 3, "assistant speaking");
        const waiting = f.state.wake; f.state.ownerJoined = true; f.state.wake();
        await until(() => f.calls.some(call => call.name === "listen") && f.state.wake !== waiting, "listening, and waiting for the next fact");
        f.state.busy(); await until(() => f.state.readers.length === 2, "a successor");
        assert.deepEqual(f.state.readers, [{ after: undefined, closed: true }, { after: "cursor-1", closed: false }]);
        const spoken = f.sent.length; await until(() => f.sent.length > spoken + 3, "still speaking");
        assert.ok(!f.calls.some(call => call.name === "send"), "the call is not over");
        f.state.session = "ended"; f.state.wake(); await until(() => f.calls.some(call => call.name === "send"), "outcome");
        assert.deepEqual(f.errors, []); assert.equal(f.state.readers.at(-1).closed, true);
    } finally { await f.assistant.close(); }
});
test("calls from other people and calls that need a camera are declined visibly", async () => {
    for (const changed of [{ from: "p-organizer" }, { medium: "voice+video" }]) {
        const f = fixture(changed); f.assistant.start();
        try { await until(() => f.calls.length > 0, "decision"); assert.deepEqual(f.calls.map(call => call.name), ["decline"]); }
        finally { await f.assistant.close(); }
        assert.deepEqual(f.sent, []);
    }
});
test("stopping during a call reports no outcome for a conversation that did not finish", async () => {
    const f = fixture(); f.assistant.start(); await until(() => f.sent.length > 1, "speaking"); await f.assistant.close();
    assert.ok(!f.calls.some(call => call.name === "send")); assert.deepEqual(f.errors, []);
});
test("the owner's selection narrows what the assistant may read and never widens it", () => {
    const readable = [{ messageId: "m-1", payload: { content_type: "text/plain" } }, { messageId: "m-2", payload: { content_type: "text/plain" } }, { messageId: "m-3", payload: { content_type: "image/png" } }];
    assert.deepEqual(permittedMessages(readable, ["m-2", "m-3", "m-private"]).map(value => value.messageId), ["m-2"]);
    assert.deepEqual(permittedMessages(readable, []), []);
    assert.match(outcomeText({ line: "x", heardMs: 0, used: 0, selected: 0 }), /No microphone audio was heard/);
});
const line = state => ({ kind: "connection", data: { session_id: "s-1", participant_id: "p-organizer", connection_id: "phone", state } });
const dial = state => ({ kind: "operation_updated", operationId: "dial-1", source: { kind: "operation-ledger" }, data: { data: { state } } });
test("a phone that did not take the call and one that never answered are told apart, and nothing is dialled again", async () => {
    for (const outcome of ["failed", "unknown"]) {
        const f = fixture(); f.state.items = [line("preparing")]; f.assistant.attend("c-1", "s-1");
        try {
            await until(() => f.state.wake, "waiting"); assert.deepEqual(f.assistant.waiting(), [{ sessionId: "s-1", conversationId: "c-1" }]);
            f.state.wake(dial("preparing")); f.state.wake = null; await until(() => f.state.wake, "still waiting"); assert.equal(f.calls.length, 0);
            f.state.items = [line("retired")]; f.state.wake(dial(outcome));
            await until(() => f.calls.some(call => call.name === "send"), "told the owner");
            assert.deepEqual(f.calls.map(call => call.name), ["give-up", "send"]); assert.equal(f.calls[1].input.text, unansweredText(outcome));
            assert.deepEqual(f.assistant.waiting(), []); assert.deepEqual(f.errors, []);
        } finally { await f.assistant.close(); }
    }
    assert.notEqual(unansweredText("failed"), unansweredText("unknown"));
});
test("a phone that hangs up ends the call only while the owner is not in it", async () => {
    // The last one answered before the assistant could read that it was dialled.
    for (const [following, dialled] of [[false, true], [true, true], [false, false]]) {
        const f = fixture(); f.state.items = [line("preparing")]; f.assistant.attend("c-1", "s-1");
        try {
            await until(() => f.state.wake, "waiting"); f.state.items = [line("ready")]; f.state.session = "accepted"; f.state.wake(...(dialled ? [dial("preparing")] : []));
            await until(() => f.calls.some(call => call.name === "listen"), "listening");
            await new Promise(done => setTimeout(done, 30));
            f.state.items = [line("retired"), ...(following ? [{ kind: "session_participant", data: { session_id: "s-1", participant_id: "p-owner", state: "present" } }] : [])];
            f.state.wake();
            if (following) { await new Promise(done => setTimeout(done, 60)); assert.ok(!f.calls.some(call => ["hung-up", "send"].includes(call.name))); continue; }
            await until(() => f.calls.some(call => call.name === "send"), "outcome");
            assert.deepEqual(f.calls.map(call => call.name), ["offer", "listen", "hung-up", "send"]); assert.match(f.calls.at(-1).input.text, /They hung up\. The other person's microphone was heard/);
        } finally { await f.assistant.close(); }
        assert.deepEqual(f.errors, []);
    }
});
test("a device that goes away has not hung up, because it may come back", async () => {
    const stream = { kind: "stream", data: { session_id: "s-1", connection_id: "phone", stream_id: "voice", medium: "audio", state: "active" } };
    const f = fixture(); f.state.items = [line("ready"), stream]; f.state.session = "accepted"; f.assistant.attend("c-1", "s-1");
    try {
        await until(() => f.calls.some(call => call.name === "listen"), "listening");
        assert.deepEqual(f.calls.find(call => call.name === "listen").input.selectors.first, { stream: "voice" });
        await new Promise(done => setTimeout(done, 30)); f.state.items = [line("retired")]; f.state.wake();
        await new Promise(done => setTimeout(done, 60)); assert.ok(!f.calls.some(call => ["hung-up", "send"].includes(call.name)));
    } finally { await f.assistant.close(); }
    assert.deepEqual(f.errors, []);
});
test("after a restart a call without sound is ended and told once, and calls that others carry on stay", async () => {
    const room = [{ kind: "session", data: { session_id: "s-1", id: "s-1", state: "active" } }, { kind: "session_participant", data: { session_id: "s-1", participant_id: "p-assistant", state: "present" } }];
    for (const [connection, told] of [["retired", ["hung-up", "send"]], ["ready", []]]) {
        const f = fixture(); Object.assign(f.state, { rooms: [{ id: "c-1", closed: false }], items: [...room, line(connection)], invitations: 0, session: "active" }); f.assistant.start();
        try { await new Promise(done => setTimeout(done, 80)); assert.deepEqual(f.calls.map(call => call.name), told); assert.deepEqual(f.errors, []);
            if (told.length) assert.equal(f.calls.at(-1).input.text, INTERRUPTED); }
        finally { await f.assistant.close(); }
    }
});
