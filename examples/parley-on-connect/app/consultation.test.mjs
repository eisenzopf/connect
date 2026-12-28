// A private talk before the owner takes over: which public SDK call follows
// which, what each person's credential does and what the page is told. The
// client here is a stand-in; Connect's own decisions are proven on a server.
import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, mkdir } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { AppIntents } from "./intents.mjs";
import { AppGateway } from "./gateway.mjs";

const root = fileURLToPath(new URL("../../../.local/gate-6/reference-app/", import.meta.url));
await mkdir(root, { recursive: true, mode: 0o700 });
const actors = Object.fromEntries(["owner", "assistant", "organizer"].map(role =>
    [role, { identityId: "id-" + role, config: role + ".toml", label: role }]));
const snake = value => Object.fromEntries(Object.entries(value).map(([key, item]) => [key.replace(/[A-Z]/g, c => "_" + c.toLowerCase()), item]));

function service() {
    const state = { records: new Map(), calls: [], hold: new Set(), refuse: new Set(), busy: new Map(), retired: [],
        devices: { assistant: "agent-device", organizer: "caller-device" } };
    state.finish = id => { state.hold.delete(id); const value = state.records.get(id); value.snapshot = { ...value.snapshot, state: "completed", revision: value.snapshot.revision + 1 }; };
    state.createClient = actor => {
        const role = Object.keys(actors).find(name => actors[name].identityId === actor.identityId);
        const operation = reference => ({
            referenceJson: () => { const value = structuredClone(reference);
                if (value.continuation?.kind === "consultation") value.continuation.record_id = "record-" + value.operation_id; return value; },
            status: async () => structuredClone(state.records.get(reference.operation_id).snapshot),
            wait: async () => structuredClone(state.records.get(reference.operation_id)),
            cancel: options => submit("operation.cancel", { conversationId: "room", sessionId: "call" }, { target: reference.operation_id }, options, {}),
            returnToRetained: (sdk, options) => submit("session.consult.return", { conversationId: "room", sessionId: "call", connectionId: reference.scope.connection_id },
                sdk, options, { id: "call" }, { kind: "consultation-return", retained_connection_id: "caller-device", consultation_record_id: "record-" + reference.operation_id }),
        });
        const submit = async (command, scope, sdk, options, value, continuation) => {
            state.calls.push({ role, command, operationId: options.operationId, sdk: structuredClone(sdk), extensions: options.extensions });
            if (state.busy.get(command) > 0) { state.busy.set(command, state.busy.get(command) - 1);
                throw Object.assign(Error("busy"), { kind: "application", certainty: "refused", problem: { code: 503 } }); }
            if (state.refuse.has(command)) throw Object.assign(Error("no"), { kind: "authentication", certainty: "refused" });
            const reference = { schema: "connect-operation-reference/1", operation_id: options.operationId, command, scope: snake(scope), ...(continuation ? { continuation } : {}) };
            state.records.set(options.operationId, { value, snapshot: { key: { operationId: options.operationId, command, scope }, recordId: "record-" + options.operationId,
                state: state.hold.has(command) ? "accepted" : "completed", revision: 1 } });
            return operation(reference);
        };
        const scope = { conversationId: "room", sessionId: "call" };
        const session = { refresh: async () => ({ id: "call", topologyRevision: 5, state: "active", media: ["audio"] }),
            consult: (sdk, options) => submit("session.consult", { ...scope, connectionId: sdk.via }, sdk, options, { session: { id: "call" } },
                { kind: "consultation", retained_connection_id: sdk.retain }),
            handoff: (sdk, options) => submit("session.handoff", { ...scope, connectionId: sdk.via }, sdk, options, {},
                { kind: "handoff", retained_connection_id: sdk.retain, source_participant: sdk.from, target_participant: sdk.to, candidate: sdk.candidate, role: sdk.role, outgoing: sdk.outgoing }),
            connections: { answerConsultation: (sdk, options) => submit("connection.offer", { ...scope, connectionId: sdk.connectionId }, sdk, options, { id: sdk.connectionId }),
                byId: connectionId => ({ refresh: async () => ({ id: connectionId, state: "active" }), end: async (sdk, options) => {
                    const operation = await submit("connection.end", { ...scope, connectionId }, sdk, options, { id: connectionId });
                    state.retired.push(connectionId); return operation; } }) } };
        const items = () => [{ kind: "session", data: { id: "call", state: "active", media: ["audio"] } }, ...Object.keys(actors).flatMap(name => [
            { kind: "session_participant", data: { session_id: "call", participant_id: "p-" + name, membership_epoch: 1, state: "present" } },
            ...(state.devices[name] ? [{ kind: "connection", data: { connection_id: state.devices[name], session_id: "call", participant_id: "p-" + name, state: state.retired.includes(state.devices[name]) ? "retired" : "active" } }] : [])])];
        return { operationKinds: Object.fromEntries(["session_consult", "session_consult_return", "session_handoff", "connection_offer", "connection_end", "operation_cancel", "session_invite"].map(name => [name, { name }])),
            operations: { restore: operation }, close: async () => {}, capabilities: { refresh: async () => ({ selectedTransport: "quic", features: [] }) },
            raw: { read: async envelope => envelope.type === "message.history" ? [{ value: { type: "ack", payload: {} } }] :
                [{ value: { type: "conversation.snapshot", payload: { items: items(), has_more: false, revision: 1, cursor: "c" } } }] },
            conversations: { byId: () => ({ refresh: async () => ({ id: "room", closed: false, revision: 1, participants: Object.keys(actors).map(name =>
                ({ id: "p-" + name, identityId: actors[name].identityId, active: true, membershipEpoch: 1 })) }),
                sessions: { byId: () => session, invite: (sdk, options) => submit("session.invite", { conversationId: "room", sessionId: sdk.sessionId }, sdk, options, { id: sdk.sessionId }) } }) } };
    };
    return state;
}
async function open(run) {
    const state = service(), directory = await mkdtemp(join(root, "consult-")), start = async () => {
        const journal = await AppIntents.open(directory);
        return { journal, gateway: new AppGateway({ journal, actors, createClient: state.createClient, createRtpPacket: () => ({}), assistant: { mode: "simulated" } }) };
    };
    let app = await start();
    const restart = async () => { await app.gateway.close(); app.journal.close(); app = await start(); return app.gateway; };
    // The owner's own saved invitation is what lets them ask the assistant.
    const prepared = app.journal.prepare("invite", { actor: "owner", command: "session.invite", scope: { conversationId: "room", sessionId: "call" }, input: { request: {}, sdk: {} } });
    assert.equal(prepared.phase, "prepared");
    try { await run(app.gateway, state, restart); } finally { await app.gateway.close(); app.journal.close(); }
}
const ids = { conversationId: "room", sessionId: "call" }, ask = { type: "session.consult", ...ids, with: "owner", retain: "organizer" };
const talk = async (gateway, role = "owner") => (await gateway.view(role, "room")).sessions[0].consultation;

test("the assistant asks, the owner joins, and only consent hands the call over", () => open(async (gateway, state) => {
    state.hold.add("session.consult");
    const { operation } = await gateway.askAssistant("owner", "ask", ask), operationId = operation.operationId;
    assert.equal((await talk(gateway)).step, "asked");
    // Whoever is on hold learns nothing of it from this app.
    assert.equal(await talk(gateway, "organizer"), null);
    state.hold.add("connection.offer");
    const joined = await gateway.command("owner", "join", { type: "consultation.join", ...ids, operationId });
    assert.equal((await talk(gateway)).step, "joining");
    state.finish(joined.operation.operationId); state.finish(operationId);
    assert.equal((await talk(gateway)).step, "private");
    const handoff = { type: "session.handoff", ...ids, operationId, outgoing: "observe" };
    await assert.rejects(gateway.askAssistant("owner", "no-consent", { ...handoff, consent: false }), { code: "app-consent-required" });
    state.hold.clear(); await gateway.askAssistant("owner", "yes", { ...handoff, consent: true });
    assert.equal((await talk(gateway)).step, "handed-over");
    const [asked, answered, moved] = state.calls;
    assert.deepEqual([asked.role, asked.command, asked.sdk.via, asked.sdk.retain], ["assistant", "session.consult", "agent-device", "caller-device"]);
    assert.deepEqual([answered.role, answered.command, answered.sdk.consultationRecordId], ["owner", "connection.offer", "record-" + operationId]);
    assert.deepEqual([moved.role, moved.sdk.from, moved.sdk.to, moved.sdk.candidate], ["assistant", "p-assistant", "p-owner", answered.sdk.connectionId]);
    assert.deepEqual(moved.extensions, { policy_ref: "record-" + joined.operation.operationId, consultation_record_id: "record-" + operationId });
}));
test("the owner can decline before joining and give the call back afterwards", () => open(async (gateway, state) => {
    state.hold.add("session.consult");
    const first = (await gateway.askAssistant("owner", "ask-1", ask)).operation.operationId;
    await gateway.askAssistant("owner", "cancel", { type: "consultation.cancel", ...ids, operationId: first });
    assert.deepEqual(state.calls.at(-1).sdk, { target: first });
    state.records.get(first).snapshot = { ...state.records.get(first).snapshot, state: "cancelled", revision: 2 };
    assert.equal((await talk(gateway)).step, "ended");
    await assert.rejects(gateway.command("owner", "late", { type: "consultation.join", ...ids, operationId: first }), { code: "app-consultation-over" });
    const second = (await gateway.askAssistant("owner", "ask-2", ask)).operation.operationId;
    await gateway.command("owner", "join", { type: "consultation.join", ...ids, operationId: second });
    state.finish(second);
    await gateway.askAssistant("owner", "back", { type: "session.consult.return", ...ids, operationId: second });
    assert.equal((await talk(gateway)).step, "returned");
}));
test("a person whose page is gone leaves the private talk, and can be asked again", () => open(async (gateway, state) => {
    await gateway.leave("owner"); assert.equal(state.calls.length, 0);
    state.hold.add("session.consult");
    const operationId = (await gateway.askAssistant("owner", "ask", ask)).operation.operationId;
    // Not joined yet: the call goes on without the owner, so nothing has to end.
    await gateway.leave("owner"); assert.equal(state.calls.length, 1);
    await gateway.command("owner", "join", { type: "consultation.join", ...ids, operationId }); state.finish(operationId);
    const device = state.devices.owner = state.calls.at(-1).sdk.connectionId; assert.equal((await talk(gateway)).step, "private");
    await gateway.leave("organizer"); assert.equal(state.retired.length, 0);
    await gateway.leave("owner"); assert.deepEqual(state.retired, [device]);
    assert.deepEqual([state.calls.at(-1).role, state.calls.at(-1).command], ["owner", "connection.end"]);
    // Connect ended the talk, although neither a return nor a takeover is on record.
    assert.equal((await talk(gateway)).step, "ended");
    const calls = state.calls.length; await gateway.leave("owner"); assert.equal(state.calls.length, calls);
    const second = (await gateway.askAssistant("owner", "ask-again", ask)).operation.operationId;
    assert.notEqual(second, operationId); assert.equal((await talk(gateway)).step, "asked");
}));
test("a lost page gives the call back although Connect is busy at that moment, and any other refusal stands", () => open(async (gateway, state) => {
    for (const [key, busy, refuse] of [["one", 1, false], ["two", 0, true]]) {
        state.hold.add("session.consult"); const operationId = (await gateway.askAssistant("owner", "ask-" + key, ask)).operation.operationId;
        await gateway.command("owner", "join-" + key, { type: "consultation.join", ...ids, operationId }); state.finish(operationId);
        const device = state.devices.owner = state.calls.at(-1).sdk.connectionId, before = state.calls.length;
        state.busy.set("connection.end", busy); if (refuse) state.refuse.add("connection.end");
        await gateway.leave("owner");
        const asked = state.calls.slice(before); assert.ok(asked.every(call => call.command === "connection.end"));
        assert.equal(asked.length, refuse ? 1 : 2); assert.equal(new Set(asked.map(call => call.operationId)).size, 1);
        assert.equal(state.retired.includes(device), !refuse); assert.equal((await talk(gateway)).step, refuse ? "private" : "ended");
    }
}));
test("nobody leaves a call that they have taken over", () => open(async (gateway, state) => {
    state.hold.add("session.consult");
    const operationId = (await gateway.askAssistant("owner", "ask", ask)).operation.operationId;
    await gateway.command("owner", "join", { type: "consultation.join", ...ids, operationId }); state.devices.owner = state.calls.at(-1).sdk.connectionId;
    state.finish(operationId); assert.equal((await talk(gateway)).step, "private");
    await gateway.askAssistant("owner", "yes", { type: "session.handoff", ...ids, operationId, outgoing: "leave", consent: true });
    await gateway.leave("owner"); assert.deepEqual(state.retired, []); assert.equal((await talk(gateway)).step, "handed-over");
}));
test("another person cannot join, ask for the assistant or use a call without sound", () => open(async (gateway, state) => {
    state.hold.add("session.consult");
    const operationId = (await gateway.askAssistant("owner", "ask", ask)).operation.operationId, before = state.calls.length;
    await assert.rejects(gateway.command("organizer", "join", { type: "consultation.join", ...ids, operationId }), { code: "app-consultation-unavailable" });
    await assert.rejects(gateway.askAssistant("organizer", "ask-as", ask), { code: "unsupported-app-action" });
    await assert.rejects(gateway.askAssistant("owner", "message", { type: "message.send" }), { code: "unsupported-app-action" });
    delete state.devices.organizer;
    await assert.rejects(gateway.askAssistant("owner", "silent", ask), { code: "app-consultation-unavailable" });
    assert.equal(state.calls.length, before);
}));
test("after a restart the same talk goes on from its recorded steps and repeats nothing", () => open(async (gateway, state, restart) => {
    state.hold.add("session.consult");
    const operationId = (await gateway.askAssistant("owner", "ask", ask)).operation.operationId;
    await gateway.command("owner", "join", { type: "consultation.join", ...ids, operationId });
    const calls = state.calls.length; gateway = await restart(); state.finish(operationId);
    assert.equal((await talk(gateway)).step, "private");
    await gateway.askAssistant("owner", "ask", ask);
    assert.equal(state.calls.length, calls);
    state.refuse.add("session.handoff");
    const refused = await gateway.askAssistant("owner", "take", { type: "session.handoff", ...ids, operationId, outgoing: "leave", consent: true });
    assert.equal(refused.error.code, "permission-denied");
    // A refused takeover leaves the private talk as it was.
    assert.equal((await talk(gateway)).step, "private");
}));
