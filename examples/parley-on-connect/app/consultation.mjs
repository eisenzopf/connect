// Before a person takes over a call: the agent in the call asks to speak to
// them in private, they join from a device of their own, and only their consent
// moves the speaking role. Connect holds the third person, isolates the private
// audio and switches everybody. This file only chooses which public SDK
// operation comes next and never connects one person's audio to another's.
import { randomUUID } from "node:crypto";

const fail = code => { const error = Error(code); error.code = code; throw error; };
const usable = state => ["ready", "active"].includes(state);
const over = new Set(["completed", "cancelled", "failed"]);

/** App action, its fields and the Connect command behind it. */
export const consultationActions = Object.freeze({
    "session.consult": { fields: ["with", "retain"], command: "session.consult" },
    "consultation.join": { fields: ["operationId"], command: "connection.offer" },
    "consultation.cancel": { fields: ["operationId"], command: "operation.cancel" },
    "session.consult.return": { fields: ["operationId"], command: "session.consult.return" },
    "session.handoff": { fields: ["operationId", "outgoing", "consent"], command: "session.handoff" },
});
export function checkConsultation(value) {
    if (value.type === "session.consult" && (typeof value.with !== "string" || typeof value.retain !== "string" || value.with === value.retain)) fail("invalid-app-request");
    if (value.type === "session.handoff" && !["leave", "observe"].includes(value.outgoing)) fail("invalid-app-request");
    // Nobody is handed a call without having said yes to it in this app.
    if (value.type === "session.handoff" && value.consent !== true) fail("app-consent-required");
}
/** One saved consultation as every step after it sees it. */
function saved(journal, sessionId, operationId) {
    const value = journal.find(entry => entry.operationId === operationId && entry.intent.command === "session.consult" &&
        entry.intent.scope.sessionId === sessionId);
    if (!value) fail("unknown-app-operation");
    return value;
}
const joinOf = (journal, operationId, role) => journal.findLast(entry => entry.intent.input.request.type === "consultation.join" &&
    entry.intent.input.request.operationId === operationId && (!role || entry.intent.actor === role));

/** Fixes every ID from current records before anything is submitted. */
export function prepareConsultation({ journal, role, action, scope, members, items, topologyRevision, conversationRevision }) {
    if (action.type === "session.consult") {
        const own = members(role), person = members(action.with), other = members(action.retain);
        const device = member => items.find(item => item.kind === "connection" && item.data.session_id === action.sessionId &&
            item.data.participant_id === member.id && usable(item.data.state))?.data.connection_id;
        const present = items.some(item => item.kind === "session_participant" && item.data.session_id === action.sessionId &&
            item.data.participant_id === person.id && item.data.membership_epoch === person.membershipEpoch && item.data.state === "present");
        const via = device(own), retain = device(other);
        if (!via || !retain || !present) fail("app-consultation-unavailable");
        return { scope: { ...scope, connectionId: via }, sdk: { via, retain, with: { first: own.id, rest: [person.id] },
            hold: "silence", expectedTopologyRevision: topologyRevision } };
    }
    const consult = saved(journal, action.sessionId, action.operationId), asked = consult.intent.input;
    if (action.type === "consultation.join") {
        // The record ID is a name, not a permission. It goes to the person who
        // was asked, and Connect checks for itself who may use it.
        if (asked.request.with !== role || !consult.snapshot?.recordId) fail("app-consultation-unavailable");
        if (over.has(consult.snapshot.state)) fail("app-consultation-over");
        const connectionId = "conn_app_" + randomUUID();
        return { scope: { ...scope, connectionId }, sdk: { connectionId, consultationRecordId: consult.snapshot.recordId,
            audio: { id: "stream_app_" + randomUUID(), kind: "audio", direction: "sendrecv", codecs: { first: "opus", rest: [] } } } };
    }
    if (consult.intent.actor !== role) fail("unknown-app-operation");
    if (action.type === "consultation.cancel") return { scope, sdk: {} };
    if (action.type === "session.consult.return") return { scope: consult.intent.scope, sdk: { expectedTopologyRevision: topologyRevision } };
    const join = joinOf(journal, action.operationId, asked.request.with);
    if (consult.snapshot?.state !== "completed" || join?.snapshot?.state !== "completed" || !join.snapshot.recordId) fail("app-consultation-unavailable");
    return { scope: consult.intent.scope, sdk: {
        handoff: { via: asked.sdk.via, from: asked.sdk.with.first, to: asked.sdk.with.rest[0], retain: asked.sdk.retain,
            candidate: join.intent.scope.connectionId, outgoing: action.outgoing, role: { scope: "session" }, expectedTopologyRevision: topologyRevision },
        // The person's own accepted device is the policy that this move rests on.
        extensions: { policy_ref: join.snapshot.recordId, consultation_record_id: consult.snapshot.recordId } } };
}
/** What a saved reference must say besides its command and scope. */
export function consultationContinuation(journal, entry) {
    const { command, input } = entry.intent, sdk = input.sdk;
    if (command === "session.consult") return { kind: "consultation", retained_connection_id: sdk.retain };
    if (command === "session.handoff") return { kind: "handoff", retained_connection_id: sdk.handoff.retain,
        source_participant: sdk.handoff.from, target_participant: sdk.handoff.to, candidate: sdk.handoff.candidate,
        role: sdk.handoff.role, outgoing: sdk.handoff.outgoing };
    if (command !== "session.consult.return") return null;
    const consult = saved(journal, entry.intent.scope.sessionId, input.request.operationId);
    return { kind: "consultation-return", retained_connection_id: consult.intent.input.sdk.retain,
        consultation_record_id: consult.snapshot.recordId };
}
export async function submitConsultation({ client, journal, session, entry, options, restore }) {
    const { command, input } = entry.intent, sdk = input.sdk;
    if (command === "session.consult") return session.consult(sdk, options);
    if (command === "session.handoff") return session.handoff(sdk.handoff, { ...options, extensions: sdk.extensions });
    if (input.request.type === "consultation.join") return session.connections.answerConsultation(sdk, options);
    const consult = restore(client, saved(journal, entry.intent.scope.sessionId, input.request.operationId));
    return command === "operation.cancel" ? consult.cancel(options) : consult.returnToRetained(sdk, options);
}

/** The steps of the latest private talk whose outcome is still open. */
export function openSteps(journal, sessionId) {
    const consult = journal.findLast(entry => entry.intent.command === "session.consult" && entry.intent.scope.sessionId === sessionId);
    if (!consult) return [];
    return [consult, ...["consultation.join", "session.consult.return", "session.handoff"].map(type => journal.findLast(entry =>
        entry.intent.input.request.type === type && entry.intent.input.request.operationId === consult.operationId))]
        .filter(entry => entry && !["prepared", "refused"].includes(entry.phase) && !(over.has(entry.snapshot?.state) && (entry.snapshot.state !== "completed" || entry.result)));
}
/** The latest private talk of one call, for the two people in it. Asked, ready,
 * private, returned and handed over are separate recorded facts. Connect ends a
 * talk by itself when the person's device is gone, which no step here records:
 * `items`, what Connect shows now, says so. */
export function describeConsultation(journal, sessionId, role, items = []) {
    const consult = journal.findLast(entry => entry.intent.command === "session.consult" && entry.intent.scope.sessionId === sessionId);
    if (!consult) return null;
    const { with: person, retain } = consult.intent.input.request;
    if (![person, consult.intent.actor].includes(role)) return null;
    const later = type => journal.findLast(entry => entry.intent.input.request.type === type && entry.intent.input.request.operationId === consult.operationId);
    const state = entry => entry ? entry.phase === "refused" ? "refused" : entry.snapshot?.state ?? "uncertain" : null;
    const join = joinOf(journal, consult.operationId, person), back = later("session.consult.return"), move = later("session.handoff");
    const device = join?.intent.scope.connectionId ?? null;
    const gone = items.some(item => item.kind === "connection" && item.data.connection_id === device && item.data.state === "retired");
    const reached = state(move) === "completed" ? "handed-over" : state(back) === "completed" ? "returned" :
        ["cancelled", "failed", "refused"].includes(state(consult)) ? "ended" :
        state(consult) === "completed" ? (move && !["failed", "cancelled", "refused"].includes(state(move)) ? "handing-over" :
            back && !["failed", "cancelled", "refused"].includes(state(back)) ? "returning" : "private") :
        join && !["failed", "cancelled", "refused"].includes(state(join)) ? "joining" : "asked";
    const step = gone && ["joining", "private"].includes(reached) ? "ended" : reached;
    return { operationId: consult.operationId, agent: consult.intent.actor, person, retained: retain, step, connectionId: device,
        states: { consultation: state(consult), device: state(join), return: state(back), handoff: state(move) } };
}
