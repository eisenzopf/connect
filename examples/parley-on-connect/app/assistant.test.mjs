// The fixture models the public SDK's shape. Real sound and real authority are
// checked by scripts/check-reference-app-stages.mjs against an installed server.
import test from "node:test";
import assert from "node:assert/strict";
import { SimulatedAssistant, permittedMessages, outcomeText } from "./assistant.mjs";
import { marker, rtp, unpack, decode } from "../fixtures/pcm.mjs";
const until = async (ready, message) => { for (let i = 0; i < 400; i++) { if (ready()) return; await new Promise(done => setTimeout(done, 5)); } assert.fail(message); };
function parked(signal) { return new Promise((_, reject) => { const stop = () => reject(Object.assign(Error(), { kind: "cancelled" }));
    if (signal.aborted) stop(); else signal.addEventListener("abort", stop, { once: true }); }); }
function fixture({ from = "p-owner", medium = "voice", selected = ["m-1"] } = {}) {
    const calls = [], sent = [], errors = [], state = { session: "inviting", ownerSound: false, wake: null, invitations: 1 };
    const done = (name, value) => (input, options) => { calls.push({ name, input, operationId: options.operationId });
        return Promise.resolve({ wait: async () => ({ value }) }); };
    const media = { refresh: async () => ({ streams: [{ id: "a", medium: "audio", streamLocalId: 1, codec: { name: "g.711-mu", params: { payload_type: 0 } } }] }),
        streamById: () => ({ sendRtp: async packet => { sent.push(packet); },
            receivePacket: async options => { do { options.signal.throwIfAborted(); await new Promise(done => setTimeout(done, 5)); } while (!state.ownerSound);
                const packet = unpack(rtp(marker(300))); return { kind: "rtp", header: { payloadType: 0 }, payload: packet.payload }; } }) };
    const connection = { media, refresh: async () => ({ streamRevision: 4 }), streams: { subscribe: (input, options) => {
        state.ownerSound = true; return done("listen", {})(input, options); } } };
    const session = { id: "s-1", conversationId: "c-1", refresh: async () => ({ topologyRevision: 2, state: state.session }),
        accept: done("accept", {}), reject: done("decline", {}), connections: { offer: done("offer", connection) } };
    const conversation = { id: "c-1", refresh: async () => ({ participants: [{ id: "p-owner", identityId: "i-owner", active: true },
        { id: "p-assistant", identityId: "i-assistant", active: true }] }),
        history: async () => ({ messages: [{ messageId: "m-1", payload: { content_type: "text/plain" } }, { messageId: "m-2", payload: { content_type: "text/plain" } }] }),
        send: done("send", {}), sessions: { byId: () => session },
        events: (_, options) => ({ ready: async () => "cursor", close: async () => {}, next: () => Promise.race([parked(options.signal),
            new Promise(done => { state.wake = () => done({ value: { sessionId: "s-1" } }); })]) }) };
    const createClient = () => ({ close: async () => calls.push({ name: "close" }), conversations: { byId: () => conversation },
        raw: { read: async () => [{ value: { type: "conversation.snapshot", payload: { items: state.ownerJoined ? [
            { kind: "connection", data: { session_id: "s-1", participant_id: "p-owner", connection_id: "k", state: "ready" } },
            { kind: "stream", data: { connection_id: "k", medium: "audio", state: "active", stream_id: "owner-audio" } }] : [] } } }] },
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
        assert.deepEqual(f.calls.find(call => call.name === "listen").input.selectors.first, { stream: "owner-audio" });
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
