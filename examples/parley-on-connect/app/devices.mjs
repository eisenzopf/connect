// One person, another device: a running call goes on at the person's own phone.
// Connect calls the phone, waits for the confirmation key and switches once; the
// device in use keeps the call until then. This file only fixes what is asked
// and says what is known about it. The number and the key stay with Connect.
const fail = code => { const error = Error(code); error.code = code; throw error; };
const usable = state => ["ready", "active"].includes(state);
const over = new Set(["completed", "cancelled", "failed"]);

/** App action, its fields and the Connect command behind it. */
export const deviceActions = Object.freeze({
    "device.phone": { fields: ["connectionId"], command: "connection.replace" },
    "device.phone.cancel": { fields: ["operationId"], command: "operation.cancel" },
});
const latest = (journal, sessionId, role) => journal.findLast(entry => entry.intent.input.request.type === "device.phone" &&
    entry.intent.scope.sessionId === sessionId && entry.intent.actor === role);
function original(journal, action, role) {
    const move = latest(journal, action.sessionId, role);
    if (!move || move.operationId !== action.operationId) fail("unknown-app-operation");
    return move;
}
/** Fixes every ID from current records. The person who is spoken to stays where
 * they are, so exactly one of them has to be reachable: an agent that only
 * listens is not that person. */
export function prepareDevice({ journal, role, phone, action, scope, own, roleOf, items, topologyRevision }) {
    if (!phone) fail("app-phone-unavailable");
    if (action.type === "device.phone.cancel") { original(journal, action, role); return { scope, sdk: {} }; }
    const devices = items.filter(item => item.kind === "connection" && item.data.session_id === action.sessionId && usable(item.data.state)).map(item => item.data);
    const others = devices.filter(device => device.participant_id !== own.id), people = others.filter(device => roleOf(device.participant_id) !== "assistant");
    const retained = people.length ? people : others;
    if (!devices.some(device => device.connection_id === action.connectionId && device.participant_id === own.id) || retained.length !== 1) fail("app-phone-unavailable");
    return { scope: { ...scope, connectionId: action.connectionId }, sdk: { retain: retained[0].connection_id,
        target: { endpoint: phone.endpointId }, expectedTopologyRevision: topologyRevision } };
}
/** What a saved reference must say besides its command and scope. */
export function deviceContinuation(entry) {
    const { command, input } = entry.intent;
    return command === "connection.replace" ? { kind: "replacement", retained_connection_id: input.sdk.retain,
        target: { kind: "endpoint", id: input.sdk.target.endpoint } } : null;
}
export function submitDevice({ client, journal, session, entry, options, restore }) {
    const { scope, input, actor } = entry.intent;
    if (input.request.type === "device.phone") return session.connections.byId(scope.connectionId).replaceDevice(input.sdk, options);
    return restore(client, original(journal, input.request, actor)).cancel(options);
}
/** Moves whose outcome is still open. */
export function openMoves(journal, sessionId, role) {
    const move = latest(journal, sessionId, role);
    return move && !["prepared", "refused"].includes(move.phase) && !(over.has(move.snapshot?.state) && (move.snapshot.state !== "completed" || move.result)) ? [move] : [];
}
/** Calling the phone, switched, not switched and uncertain are different facts.
 * Connect does not say whether the phone rings or waits for the key. */
export function describeDevice(journal, sessionId, role) {
    const move = latest(journal, sessionId, role); if (!move) return null;
    const state = move.phase === "refused" ? "refused" : move.snapshot?.state ?? "unknown";
    return { operationId: move.operationId, from: move.intent.scope.connectionId, connectionId: move.result?.movedConnectionId ?? null,
        step: state === "completed" ? "switched" : ["failed", "refused"].includes(state) ? "not-switched" : state === "cancelled" ? "cancelled" :
            state === "unknown" || state === "interrupted" ? "uncertain" : "calling" };
}
