// A running call that goes on at the owner's phone: what is asked of Connect,
// for whom, and what the page may say. Connect's own decisions are proven on a
// server by scripts/check-reference-app-devices.mjs.
import test from "node:test";
import assert from "node:assert/strict";
import { describeDevice, deviceContinuation, openMoves, prepareDevice, submitDevice } from "./devices.mjs";

const connection = (id, person, state = "active", session = "call") => ({ kind: "connection", data: { connection_id: id, session_id: session, participant_id: "p-" + person, state } });
const input = (patch = {}) => ({ journal: { findLast: () => undefined }, role: "owner", phone: { endpointId: "my-phone" }, scope: { conversationId: "room", sessionId: "call" },
    action: { type: "device.phone", sessionId: "call", connectionId: "browser" }, own: { id: "p-owner" }, roleOf: member => member.slice(2), topologyRevision: 7,
    items: [connection("browser", "owner"), connection("theirs", "booker"), connection("gone", "booker", "retired"), connection("elsewhere", "organizer", "active", "other-call")], ...patch });
const journal = entries => ({ findLast: matches => entries.findLast(matches) });
const move = (state, patch = {}) => ({ operationId: "move-1", phase: "observed", snapshot: state && { state }, intent: { actor: "owner", command: "connection.replace",
    scope: { conversationId: "room", sessionId: "call", connectionId: "browser" }, input: { request: { type: "device.phone" }, sdk: { retain: "theirs", target: { endpoint: "my-phone" } } } }, ...patch });

test("the phone comes from the setup and the other person keeps their device", () => {
    const prepared = prepareDevice(input());
    assert.deepEqual(prepared, { scope: { conversationId: "room", sessionId: "call", connectionId: "browser" },
        sdk: { retain: "theirs", target: { endpoint: "my-phone" }, expectedTopologyRevision: 7 } });
    // An assistant that only listens after a takeover is not the person spoken to.
    assert.equal(prepareDevice(input({ items: [...input().items, connection("agent", "assistant")] })).sdk.retain, "theirs");
    assert.equal(prepareDevice(input({ items: [connection("browser", "owner"), connection("agent", "assistant")] })).sdk.retain, "agent");
});
test("without a phone, another person or one's own current device nothing is asked", () => {
    for (const patch of [{ phone: undefined }, { items: [connection("browser", "owner")] }, { items: [connection("browser", "booker"), connection("theirs", "booker")] },
        { items: [connection("browser", "owner", "retired"), connection("theirs", "booker")] }, { items: [...input().items, connection("third", "organizer")] }])
        assert.throws(() => prepareDevice(input(patch)), { code: "app-phone-unavailable" });
});
test("only the person who asked can cancel, and only the change they see", async () => {
    const own = journal([move("preparing")]), action = { type: "device.phone.cancel", sessionId: "call", operationId: "move-1" }, cancelled = [];
    assert.deepEqual(prepareDevice(input({ journal: own, action })).sdk, {});
    assert.throws(() => prepareDevice(input({ journal: own, action, role: "booker" })), { code: "unknown-app-operation" });
    assert.throws(() => prepareDevice(input({ journal: own, action: { ...action, operationId: "move-0" } })), { code: "unknown-app-operation" });
    await submitDevice({ journal: own, session: null, options: { operationId: "cancel-1" }, restore: (_, entry) => ({ cancel: options => cancelled.push([entry.operationId, options.operationId]) }),
        entry: { intent: { actor: "owner", scope: { sessionId: "call" }, input: { request: action } } } });
    assert.deepEqual(cancelled, [["move-1", "cancel-1"]]);
    assert.deepEqual(deviceContinuation(move("preparing")), { kind: "replacement", retained_connection_id: "theirs", target: { kind: "endpoint", id: "my-phone" } });
});
test("switched, not switched, cancelled and uncertain are told apart", () => {
    const step = entry => describeDevice(journal([entry]), "call", "owner").step;
    for (const [state, expected] of Object.entries({ accepted: "calling", preparing: "calling", ready: "calling", committing: "calling", completed: "switched",
        failed: "not-switched", cancelled: "cancelled", unknown: "uncertain", interrupted: "uncertain" })) assert.equal(step(move(state)), expected, state);
    assert.equal(step(move(null, { phase: "refused" })), "not-switched"); assert.equal(step(move(null, { phase: "uncertain" })), "uncertain");
    assert.equal(describeDevice(journal([move("completed")]), "call", "booker"), null); assert.equal(describeDevice(journal([move("completed")]), "other-call", "owner"), null);
    // Asked again while open or uncertain, and once more for the result. Never submitted again.
    const open = entry => openMoves(journal([entry]), "call", "owner").length;
    assert.deepEqual([move("preparing"), move("unknown"), move("completed"), move("completed", { result: {} }), move("failed"), move(null, { phase: "refused" })].map(open), [1, 1, 1, 0, 0, 0]);
});
