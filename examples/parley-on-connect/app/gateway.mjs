// Communications use public installed NodeClient handles only. No service,
// Store, provider, internal helper protocol or model implementation is imported.
import { AppMediaBridge } from "./media.mjs";
import { checkedFile } from "./files.mjs";
import { checkConsultation, consultationActions, consultationContinuation, describeConsultation, openSteps, prepareConsultation, submitConsultation } from "./consultation.mjs";
import { describeDevice, deviceActions, deviceContinuation, openMoves, prepareDevice, submitDevice } from "./devices.mjs";
import { steady } from "./steady.mjs";
import { sessionAllowsMedia } from "./ui/media-session.mjs";
import { randomUUID } from "node:crypto";
import { isDeepStrictEqual, inspect } from "node:util";
import { performance } from "node:perf_hooks";

const id = value => typeof value === "string" && /^[A-Za-z0-9._~-]{1,128}$/.test(value);
const kinds = Object.freeze({ "conversation.create": "conversation_create", "message.send": "message_send",
    "session.invite": "session_invite", "session.accept": "session_accept", "session.reject": "session_reject",
    "session.cancel": "session_cancel", "session.end": "session_end", "connection.update": "connection_update",
    "connection.offer": "connection_offer", "connection.end": "connection_end",
    "stream.subscribe": "stream_subscribe", "stream.unsubscribe": "stream_unsubscribe",
    "conversation.participant.add": "conversation_participant_add", "session.consult": "session_consult",
    "session.consult.return": "session_consult_return", "session.handoff": "session_handoff", "connection.replace": "connection_replace", "operation.cancel": "operation_cancel" });
// A message with a file is one Connect message; only the app's own action differs.
const commandFor = type => type === "file.send" ? "message.send" : (consultationActions[type] ?? deviceActions[type])?.command ?? type;
const fail = code => { const error = Error(code); error.code = code; throw error; };
const copy = value => structuredClone(value);
const readStamp = () => ({ at: performance.now(), loop: performance.eventLoopUtilization(), cpu: process.cpuUsage() });
function readTiming(stamp) {
    const loop = performance.eventLoopUtilization(stamp.loop);
    const cpu = process.cpuUsage(stamp.cpu);
    return { elapsedMs: Math.ceil(performance.now() - stamp.at),
        eventLoopActiveMs: Math.ceil(loop.active), eventLoopIdleMs: Math.ceil(loop.idle),
        cpuUserMs: Math.ceil(cpu.user / 1000), cpuSystemMs: Math.ceil(cpu.system / 1000) };
}
function closed(value, keys) {
    if (!value || Array.isArray(value) || Object.getPrototypeOf(value) !== Object.prototype ||
        Object.keys(value).sort().join() !== [...keys].sort().join()) fail("invalid-app-request");
}
function request(value) {
    if (!Object.hasOwn(kinds, commandFor(value?.type))) fail("unsupported-app-action");
    switch (value.type) {
        case "conversation.create": closed(value, ["type", "recipients"]); break;
        case "message.send": closed(value, ["type", "conversationId", "recipients", "text", ...(Object.hasOwn(value, "about") ? ["about"] : [])]);
            if (Object.hasOwn(value, "about") && !id(value.about)) fail("invalid-app-request");
            if (typeof value.text !== "string" || !value.text.trim() || Buffer.byteLength(value.text) > 8192) fail("invalid-app-request"); break;
        case "conversation.participant.add": closed(value, ["type", "conversationId", "recipients"]);
            if (value.recipients?.length !== 1) fail("invalid-app-request"); break;
        case "session.consult": case "consultation.join": case "consultation.cancel": case "session.consult.return": case "session.handoff":
            closed(value, ["type", "conversationId", "sessionId", ...consultationActions[value.type].fields]); checkConsultation(value); break;
        case "device.phone": case "device.phone.cancel": closed(value, ["type", "conversationId", "sessionId", ...deviceActions[value.type].fields]); break;
        case "file.send": closed(value, ["type", "conversationId", "recipients", "file"]);
            checkedFile(value.file); break;
        case "session.invite": closed(value, ["type", "conversationId", "recipients", "medium", ...(Object.hasOwn(value, "context") ? ["context"] : [])]);
            // The owner's explicit choice of messages the assistant may use.
            if (Object.hasOwn(value, "context") && (!Array.isArray(value.context) || value.context.length > 20 ||
                value.context.some(v => !id(v)) || new Set(value.context).size !== value.context.length ||
                !value.recipients?.includes("assistant") || value.medium !== "voice")) fail("invalid-app-request");
            if (!["text-chat", "voice", "voice+video"].includes(value.medium)) fail("unsupported-app-action"); break;
        case "connection.update": closed(value, ["type", "conversationId", "sessionId", "connectionId", "action"]);
            if (!["mute", "unmute", "hold", "resume"].includes(value.action)) fail("unsupported-app-action"); break;
        case "connection.offer": closed(value, ["type", "conversationId", "sessionId", "medium"]);
            if (!["voice", "voice+video"].includes(value.medium)) fail("unsupported-app-action"); break;
        case "connection.end": closed(value, ["type", "conversationId", "sessionId", "connectionId"]); break;
        case "stream.subscribe": case "stream.unsubscribe":
            closed(value, ["type", "conversationId", "sessionId", "connectionId", "medium", ...(value.type === "stream.subscribe" ? ["peer"] : [])]);
            if (!["audio", "video"].includes(value.medium)) fail("unsupported-app-action");
            if (value.type === "stream.subscribe" && !id(value.peer)) fail("invalid-app-request"); break;
        default: closed(value, ["type", "conversationId", "sessionId"]);
    }
    for (const key of ["conversationId", "sessionId", "connectionId", "operationId", "with", "retain"])
        if (key in value && !id(value[key])) fail("invalid-app-request");
    if ("recipients" in value && (!Array.isArray(value.recipients) || !value.recipients.length ||
        value.recipients.length > 4 || value.recipients.some(v => !id(v)) || new Set(value.recipients).size !== value.recipients.length))
        fail("invalid-app-request");
    return copy(value);
}
function savedReference(saved, continuation) {
    return saved.reference ?? { ...(continuation ? { continuation } : {}), schema: "connect-operation-reference/1", operation_id: saved.operationId,
        command: saved.intent.command, scope: Object.fromEntries(Object.entries(saved.intent.scope)
            .map(([key, value]) => [key.replace(/[A-Z]/g, c => "_" + c.toLowerCase()), value])) };
}
export function publicError(error) {
    const local = new Set(["invalid-app-request", "unsupported-app-action", "different-original-intent", "unknown-app-actor",
        "unknown-app-operation", "app-request-capacity", "app-intent-capacity", "app-snapshot-capacity", "app-resync-required", "app-reconnecting", "app-file-size", "app-files-unavailable", "app-media-busy", "app-media-stopped",
        "app-consent-required", "app-consultation-unavailable", "app-consultation-over", "app-citation-unavailable", "app-phone-unavailable"]);
    if (local.has(error?.code)) return { code: error.code };
    if (error?.kind === "authentication" || error?.problem?.category === "forbidden" ||
        (error?.name === "ConnectError" && ["forbidden", "unauthorized"].includes(error.code))) return { code: "permission-denied" };
    if (error?.certainty === "refused") return { code: "action-refused" };
    if (["validation", "configuration", "unsupported", "conflict", "resync-required"].includes(error?.kind)) return { code: error.kind };
    return { code: "offline-or-uncertain" };
}

/** App-owned routing/presentation. Journal hints never grant membership or
 * capture authority; every read and action goes through the current SDK actor. */
export class AppGateway {
    #media; #journal; #actors; #factory; #files; #assistant; #onError; #clients = new Map(); #reads = new Map(); #flights = new Map(); #reconnects = new Map(); #closed = false; #closing;
    constructor({ journal, actors, createClient, createRtpPacket, createFiles, assistant = null, onError = () => {} }) {
        if (!journal || typeof createClient !== "function" || !actors || Object.keys(actors).length > 5) fail("invalid-app-request");
        for (const [role, actor] of Object.entries(actors))
            if (!["owner", "assistant", "booker", "organizer", "observer"].includes(role) ||
                !id(actor.identityId) || typeof actor.config !== "string" || typeof actor.label !== "string" ||
                (actor.phone && (!id(actor.phone.endpointId) || typeof actor.phone.config !== "string"))) fail("invalid-app-request");
        if (typeof onError !== "function" || (createFiles !== undefined && typeof createFiles !== "function")) fail("invalid-app-request");
        this.#files = createFiles; this.#assistant = assistant;
        this.#journal = journal; this.#actors = copy(actors); this.#factory = createClient; this.#onError = onError;
        this.#media = new AppMediaBridge({ openConnection: (role, binding, options) => this.#openMedia(role, binding, options),
            createPacket: createRtpPacket });
    }
    [inspect.custom]() { return "AppGateway(private)"; }
    toJSON() { return { kind: "app-gateway" }; }
    #actor(role) {
        if (this.#closed || !Object.hasOwn(this.#actors, role)) fail("unknown-app-actor");
        return this.#actors[role];
    }
    #client(role) {
        const actor = this.#actor(role);
        if (this.#reconnects.has(role)) fail("app-reconnecting");
        if (!this.#clients.has(role)) this.#clients.set(role, this.#factory(actor));
        return this.#clients.get(role);
    }
    /** Moving to a phone is a right of its own, so it has a client of its own.
     * Everything else in the app keeps working without it. */
    #clientFor(role, type) {
        if (!Object.hasOwn(deviceActions, type)) return this.#client(role);
        const actor = this.#actor(role), name = role + ":phone";
        if (!actor.phone) fail("app-phone-unavailable");
        if (this.#reconnects.has(role)) fail("app-reconnecting");
        if (!this.#clients.has(name)) this.#clients.set(name, this.#factory({ ...actor, config: actor.phone.config }));
        return this.#clients.get(name);
    }
    #options() { return { timeoutMs: 5000, signal: AbortSignal.timeout(5000) }; }
    #readShared(role, kind, input, read) {
        const client = this.#client(role), key = JSON.stringify([role, kind, input]);
        const current = this.#reads.get(key);
        if (current?.client === client) return current.work;
        if (this.#reads.size >= 32) fail("app-request-capacity");
        const slot = { client };
        const currentOwner = () => !this.#closed && !this.#reconnects.has(role) && this.#clients.get(role) === client;
        // Share only an identical read already in flight on this exact actor
        // and SDK owner. There is no retained snapshot or authorization cache.
        slot.work = steady(async () => {
            if (!currentOwner()) fail("app-resync-required");
            return read(client);
        }).then(value => {
            if (!currentOwner()) fail("app-resync-required");
            return value;
        }, error => {
            if (!currentOwner()) fail("app-resync-required");
            throw error;
        }).finally(() => { if (this.#reads.get(key) === slot) this.#reads.delete(key); });
        this.#reads.set(key, slot); return slot.work;
    }
    contacts(role) {
        this.#actor(role);
        return Object.entries(this.#actors).filter(([name]) => name !== role)
            .map(([name, actor]) => ({ role: name, label: actor.label }));
    }
    /** What can answer a voice call to the assistant here, before anyone calls. */
    assistant() { return { mode: this.#assistant?.mode ?? "manual", voice: Boolean(this.#assistant), waiting: this.#assistant?.waiting?.() ?? [] }; }
    #fileClient(role) {
        const actor = this.#actor(role);
        if (!this.#files || !actor.files) fail("app-files-unavailable");
        return this.#files(actor);
    }
    file(role, conversationId, fileId) { return this.#fileClient(role).read(conversationId, fileId); }
    /** The owner's saved choice for one call; it grants no access to a message. */
    permittedContext(sessionId) {
        const saved = this.#journal.find(value => value.intent.command === "session.invite" && value.intent.scope.sessionId === sessionId);
        return saved?.intent.input.request.context ?? [];
    }
    /** The private talk of one call, for the two people it is about. */
    async #consultation(role, sessionId, items) {
        if (!describeConsultation(this.#journal, sessionId, role)) return null;
        // Every open step is read again under the actor who asked for it.
        await Promise.all(openSteps(this.#journal, sessionId).map(entry =>
            this.recover(entry.intent.actor, entry.operationId).catch(error => this.#onError(error, { phase: "consultation-status" }))));
        return describeConsultation(this.#journal, sessionId, role, items);
    }
    /** Nobody looks at this person's page any more. Their device lives in this
     * process, so Connect cannot see that they left. In a private talk somebody
     * else is on hold for them: ending their device lets Connect end the talk and
     * give the call back. Any other call stays as it is. */
    async leave(role) {
        const talk = this.#journal.findLast(entry => entry.intent.command === "session.consult" && entry.intent.input.request.with === role);
        if (!talk) return;
        const { conversationId, sessionId } = talk.intent.scope, items = await steady(() => this.#topology(role, conversationId, this.#options()));
        const current = await this.#consultation(role, sessionId, items);
        if (!["joining", "private"].includes(current?.step)) return;
        await this.command(role, "left_" + talk.operationId, { type: "connection.end", conversationId, sessionId, connectionId: current.connectionId });
    }
    /** The last change of device in one call, for the person who asked for it. */
    async #device(role, sessionId) {
        await Promise.all(openMoves(this.#journal, sessionId, role).map(entry =>
            this.recover(role, entry.operationId).catch(error => this.#onError(error, { phase: "device-status" }))));
        return describeDevice(this.#journal, sessionId, role);
    }
    /** The owner asks the simulated assistant for its next step in their call.
     * The assistant acts with its own credential, and Connect decides. */
    async askAssistant(role, clientKey, input) {
        const places = input?.type === "session.invite" && input.medium === "voice" && !input.recipients?.includes("owner");
        const inside = ["session.consult", "session.consult.return", "session.handoff", "consultation.cancel", "session.cancel"].includes(input?.type) &&
            this.#journal.find(entry => ["owner", "assistant"].includes(entry.intent.actor) && entry.intent.command === "session.invite" &&
                entry.intent.scope.sessionId === input.sessionId);
        if (role !== "owner" || !this.#assistant || !(places || inside)) fail("unsupported-app-action");
        const { operation, error } = await this.command("assistant", clientKey, input);
        if (places && operation.submission !== "refused" && !["failed", "cancelled"].includes(operation.state))
            this.#assistant.attend(input.conversationId, this.#journal.read(operation.operationId).intent.scope.sessionId);
        return { operation: { operationId: operation.operationId, submission: operation.submission, state: operation.state }, ...(error ? { error } : {}) };
    }
    progress(role) { this.#actor(role); return this.#journal.progress(role); }
    lookupKey(role, clientKey) {
        this.#actor(role); const saved = this.#journal.lookup(clientKey);
        if (!saved || saved.intent.actor !== role) return null;
        return this.progress(role).find(value => value.operationId === saved.operationId);
    }
    async capabilities(role) {
        return this.#readShared(role, "capabilities", null, async client => {
            const value = await client.capabilities.refresh(this.#options());
            return { transport: value.selectedTransport, features: [...value.features] };
        });
    }
    async #raw(role, type, payload, conversationId, options = this.#options(), client = this.#client(role)) {
        const envelope = { v: 2, id: "app_read_" + randomUUID(), ts: new Date().toISOString(), type, payload,
            ...(conversationId ? { cid: conversationId } : {}) };
        return (await client.raw.read(envelope, options)).map(item => item.value);
    }
    async conversations(role, cursor) {
        if (cursor !== undefined && (typeof cursor !== "string" || cursor.length > 2048)) fail("invalid-app-request");
        return this.#readShared(role, "conversations", cursor ?? null, async client => {
            const frames = await this.#raw(role, "conversation.list", { limit: 20, ...(cursor ? { cursor } : {}) }, undefined, this.#options(), client);
            const ack = frames.find(frame => frame.type === "ack"), page = ack?.payload?.details?.page;
            if (!page || !Array.isArray(page.conversations) || page.conversations.length > 20) fail("app-resync-required");
            return { conversations: page.conversations.map(value => {
                if (!id(value.id) || typeof value.closed !== "boolean") fail("app-resync-required");
                return { id: value.id, closed: value.closed };
            }), cursor: page.next_cursor ?? null };
        });
    }
    async #topology(role, cid, options, client) {
        let page, cursor, revision, watermark; const items = [];
        // Let the server select a page within its configured limit. The wire
        // maximum (127) can exceed an installation's page size (100 by default).
        // Even a one-item page keeps the same total ceiling and shared deadline.
        for (let count = 0; count < 2048; count++) {
            const frames = await this.#raw(role, "conversation.get", page ? { page } : {}, cid, options, client);
            const snapshot = frames.find(frame => frame.type === "conversation.snapshot")?.payload;
            if (!snapshot || !Array.isArray(snapshot.items) || typeof snapshot.has_more !== "boolean") fail("app-resync-required");
            if (revision === undefined) { revision = snapshot.revision; watermark = snapshot.cursor; }
            else if (snapshot.revision !== revision || snapshot.cursor !== watermark) fail("app-resync-required");
            items.push(...snapshot.items);
            if (items.length > 2048) fail("app-snapshot-capacity");
            if (!snapshot.has_more) return items;
            if (snapshot.items.length === 0) fail("app-resync-required");
            cursor = snapshot.next_page;
            if (typeof cursor !== "string" || cursor === page) fail("app-resync-required");
            page = cursor;
        }
        fail("app-snapshot-capacity");
    }
    /** What is known about the way of one's own latest messages to each reader.
     * Accepted by Connect, handed to a phone company and delivered are different
     * facts. A failed read says nothing about the message. */
    async #deliveries(client, cid, own, messages, participants, options) {
        const latest = messages.filter(message => message.payload.from === own.id).slice(-5).map(message => message.payload.msg_id);
        return new Map(await Promise.all(latest.map(async messageId => {
            try {
                const seen = await client.conversations.byId(cid).receipts(messageId, options), last = new Map();
                for (const value of [...seen].sort((one, other) => one.observedAt - other.observedAt)) last.set(value.participantId + "/" + value.channel, value);
                return [messageId, [...last.values()].map(value => ({ label: participants.find(p => p.id === value.participantId)?.label ?? "Former participant",
                    channel: value.channel, state: value.state }))];
            } catch (error) { this.#onError(error, { phase: "message-receipts" }); return [messageId, null]; }
        })));
    }
    async view(role, cid, historyCursor) {
        if (historyCursor !== undefined && historyCursor !== null &&
            (typeof historyCursor !== "string" || historyCursor.length > 2048)) fail("invalid-app-request");
        return this.#readShared(role, "view", [cid, historyCursor ?? null], async client => {
            const options = this.#options();
            const conversation = await client.conversations.byId(cid).refresh(options);
            const items = await this.#topology(role, cid, options, client);
            const own = conversation.participants.find(p => p.identityId === this.#actor(role).identityId && p.active);
            if (!own) fail("app-resync-required");
            const history = await this.#raw(role, "message.history", { limit: 50, include_attachments: true,
                ...(historyCursor ? { cursor: historyCursor } : {}) }, cid, options, client);
            const label = identity => Object.values(this.#actors).find(actor => actor.identityId === identity)?.label ?? "Participant";
            const participants = conversation.participants.filter(p => p.active).map(p =>
                ({ id: p.id, label: label(p.identityId), role: Object.entries(this.#actors).find(([, a]) => a.identityId === p.identityId)?.[0] ?? null }));
            const sent = history.filter(frame => frame.type === "message.send");
            const deliveries = await this.#deliveries(client, cid, own, sent, participants, options);
            const messages = sent.map(frame => {
                const message = frame.payload;
                const text = message.content_type === "text/plain" ? (message.body_encoding === "base64" ?
                    new TextDecoder("utf-8", { fatal: true }).decode(Buffer.from(message.body, "base64")) : message.body) : "[Attachment or non-text message]";
                return { id: message.msg_id, from: participants.find(p => p.id === message.from)?.label ?? "Former participant",
                    role: participants.find(p => p.id === message.from)?.role ?? null, text,
                    to: (Array.isArray(message.to) ? message.to : []).filter(member => member !== message.from).map(member => participants.find(p => p.id === member))
                        .map(person => ({ label: person?.label ?? "Former participant", role: person?.role ?? null })),
                    ...(deliveries.has(message.msg_id) ? { deliveries: deliveries.get(message.msg_id) } : {}),
                    files: (message.attachments ?? []).map(file => ({ id: file.id, mediaType: file.content_type, size: file.size_bytes })) };
            });
            // A snapshot is not ordered. People read calls from first to last. The
            // time has whole seconds: of two in one second, the closed call was first.
            const open = session => !["ended", "failed", "rejected", "cancelled"].includes(session.state);
            const sessions = items.filter(item => item.kind === "session").map(item => item.data)
                .sort((one, other) => (one.created_at ?? 0) - (other.created_at ?? 0) || open(one) - open(other));
            const appearances = items.filter(item => item.kind === "session_participant" &&
                item.data.participant_id === own.id && item.data.membership_epoch === own.membershipEpoch).map(item => item.data);
            const talks = new Map(await Promise.all(sessions.map(async session => [session.id, await this.#consultation(role, session.id, items)])));
            const moves = new Map(await Promise.all(sessions.map(async session => [session.id, await this.#device(role, session.id)])));
            return { conversation: { id: cid, closed: conversation.closed }, participants, messages, phone: Boolean(this.#actor(role).phone),
                historyCursor: history.find(frame => frame.type === "ack")?.payload?.next_cursor ?? null,
                sessions: sessions.map(session => ({ id: session.id, state: session.state, media: session.media, consultation: talks.get(session.id), device: moves.get(session.id),
                    appearance: appearances.find(p => p.session_id === session.id)?.state ?? "unavailable",
                    // Being invited, having joined and having working sound are
                    // three separate facts, each read from its own record.
                    people: participants.filter(person => person.id !== own.id).flatMap(person => {
                        const epoch = conversation.participants.find(p => p.id === person.id)?.membershipEpoch;
                        const appearance = items.find(v => v.kind === "session_participant" && v.data.session_id === session.id &&
                            v.data.participant_id === person.id && v.data.membership_epoch === epoch)?.data.state;
                        return appearance === undefined ? [] : [{ role: person.role, label: person.label, appearance,
                            soundReady: items.some(v => v.kind === "connection" && v.data.session_id === session.id &&
                                v.data.participant_id === person.id && ["ready", "active"].includes(v.data.state)) }];
                    }) })),
                connections: items.filter(item => item.kind === "connection" && item.data.participant_id === own.id)
                    .map(item => ({ id: item.data.connection_id, sessionId: item.data.session_id, state: item.data.state,
                        media: [...new Set(items.filter(v => v.kind === "stream" && v.data.connection_id === item.data.connection_id).map(v => v.data.medium))],
                        peers: participants.filter(peer => peer.id !== own.id && peer.role && items.some(v =>
                            v.kind === "session_participant" && v.data.session_id === item.data.session_id &&
                            v.data.participant_id === peer.id && v.data.state === "present" && v.data.membership_epoch ===
                                conversation.participants.find(p => p.id === peer.id)?.membershipEpoch) && items.some(v =>
                            v.kind === "connection" && v.data.session_id === item.data.session_id && v.data.participant_id === peer.id &&
                            ["ready", "active"].includes(v.data.state))).map(peer => ({ role: peer.role, label: peer.label })) })),
                sampledAt: Date.now() };
        });
    }
    async #openMedia(role, binding, options) {
        const client = this.#client(role);
        // Admission and supervision share one separately owned read-only
        // client. Neither can queue behind or fence the UI mutation owner.
        const observer = this.#factory(this.#actor(role));
        let closing;
        const close = () => closing ??= observer.close({ timeoutMs: 2000 });
        const admittedAt = performance.now();
        let phase = "open-current-snapshot", stamp = readStamp();
        try {
            // One coherent current snapshot already contains the Conversation,
            // active membership/epoch, accepted Session, appearance and physical
            // Connection generation. Do not compose several serialized reads.
            const items = await this.#topology(role, binding.conversationId, options, observer);
            const unique = (kind, select) => {
                const matches = items.filter(v => v.kind === kind && select(v.data));
                if (matches.length !== 1) fail("app-resync-required"); return matches[0].data;
            };
            const conversation = unique("conversation", v => v.conversation_id === binding.conversationId);
            const own = unique("participant", v => v.identity_id === this.#actor(role).identityId && v.active === true &&
                v.conversation_id === binding.conversationId);
            const session = unique("session", v => v.id === binding.sessionId);
            const physical = unique("connection", v => v.connection_id === binding.connectionId &&
                v.session_id === binding.sessionId && v.participant_id === own.participant_id &&
                v.membership_epoch === own.membership_epoch);
            if (conversation.closed !== false || !sessionAllowsMedia(session.state) ||
                !id(own.participant_id) || !Number.isSafeInteger(own.membership_epoch) || own.membership_epoch < 1 ||
                !Number.isSafeInteger(physical.generation) || physical.generation < 1 ||
                !["ready", "active"].includes(physical.state) ||
                !items.some(v => v.kind === "session_participant" && v.data.session_id === binding.sessionId &&
                    v.data.participant_id === own.participant_id && v.data.membership_epoch === own.membership_epoch &&
                    v.data.state === "present")) fail("app-resync-required");
            const connection = client.conversations.byId(binding.conversationId).sessions.byId(binding.sessionId)
                .connections.byId(binding.connectionId), media = connection.media;
            phase = "open-native-negotiation"; stamp = readStamp();
            const negotiation = await media.refresh(options);
            if (this.#client(role) !== client) fail("app-media-stopped");
            const check = async opts => {
                try {
                    if (this.#client(role) !== client) fail("app-media-stopped");
                    const negotiation = await media.refresh(opts);
                    if (this.#client(role) !== client) fail("app-media-stopped");
                    return { generation: physical.generation, negotiation };
                } catch (error) { this.#onError(error, { phase: "packet-native-negotiation" }); throw error; }
            };
            // A deadline fences its entire Node SDK control owner. Keep media
            // supervision on its own read-only client so UI snapshot/mutation
            // traffic cannot queue ahead of it or lose its original owner.
            // The original client alone retains the native media handles.
            const observed = observer.conversations.byId(binding.conversationId).sessions.byId(binding.sessionId)
                .connections.byId(binding.connectionId);
            const controlCheck = async opts => {
                const stamp = readStamp();
                try {
                    if (this.#client(role) !== client) fail("app-media-stopped");
                    return await observed.refresh(opts);
                } catch (error) {
                    if (opts.signal?.reason?.name !== "AbortError") this.#onError(error, { phase: "media-control-supervision", ...readTiming(stamp) });
                    throw error;
                }
            };
            return { generation: physical.generation, negotiation, media, check, controlCheck, close };
        } catch (error) {
            this.#onError(error, { phase, ...readTiming(stamp), totalElapsedMs: Math.ceil(performance.now() - admittedAt) });
            await close(); throw error;
        }
    }
    mediaOpen(role, owner, binding) { this.#actor(role); return this.#media.open(role, owner, binding); }
    mediaSend(role, owner, input) { this.#actor(role); return this.#media.send(role, owner, input); }
    mediaReceive(role, owner, input) { this.#actor(role); return this.#media.receive(role, owner, input); }
    mediaRetire(role, owner, input) { this.#actor(role); return this.#media.retire(role, owner, input); }
    mediaCloseOwner(owner) { return this.#media.closeOwner(owner); }
    #recipients(role, names) {
        return names.map(name => { if (name === role) fail("invalid-app-request"); return this.#actor(name).identityId; });
    }
    /** Quote a message this person can read right now, with who wrote it. What
     * the page remembers, or was once allowed to see, is not a source. */
    async #cite(role, client, action, options) {
        const messages = (await client.conversations.byId(action.conversationId).history({ limit: 50 }, options)).messages;
        const source = messages.find(message => message.messageId === action.about && message.payload?.content_type === "text/plain");
        if (!source) fail("app-citation-unavailable");
        const current = await client.conversations.byId(action.conversationId).refresh(options);
        const author = current.participants.find(person => person.id === source.payload.from)?.identityId;
        const name = Object.values(this.#actors).find(actor => actor.identityId === author)?.label ?? "Former participant";
        const text = source.payload.body_encoding === "base64" ? new TextDecoder("utf-8", { fatal: true }).decode(Buffer.from(source.payload.body, "base64")) : source.payload.body;
        const short = [...text]; return name + " wrote: “" + (short.length > 600 ? short.slice(0, 600).join("") + "…" : text) + "”\n\n";
    }
    async #prepare(role, action) {
        const client = this.#client(role), options = this.#options(), scope = {};
        if (action.type === "conversation.create") return { scope, sdk: {
            participants: this.#recipients(role, action.recipients), policy: "persistent" } };
        scope.conversationId = action.conversationId;
        const conversation = client.conversations.byId(action.conversationId);
        const current = await conversation.refresh(options);
        if (current.closed) fail("invalid-app-request");
        if (action.type === "conversation.participant.add") {
            const [identityId] = this.#recipients(role, action.recipients);
            if (current.participants.some(p => p.identityId === identityId && p.active)) fail("invalid-app-request");
            return { scope, sdk: { identityId, kind: action.recipients[0] === "assistant" ? "ai" : "human", role: "participant", expectedRevision: current.revision } };
        }
        if (["message.send", "file.send", "session.invite"].includes(action.type)) {
            const recipients = this.#recipients(role, action.recipients).map(identity => {
                const member = current.participants.find(p => p.identityId === identity && p.active);
                if (!member) fail("invalid-app-request"); return member.id;
            });
            if (action.type === "message.send") return { scope, sdk: { messageId: "msg_app_" + randomUUID(),
                to: { first: recipients[0], rest: recipients.slice(1) }, text: action.about ? await this.#cite(role, client, action, options) + action.text : action.text } };
            if (action.type === "file.send") {
                this.#fileClient(role);
                return { scope, sdk: { messageId: "msg_app_" + randomUUID(), recipients, text: "Shared a file: " + action.file.name } };
            }
            // The assistant and every telephone speak G.711, and a call may go on at
            // a telephone later. Connect converts between it and a browser's Opus.
            const sessionId = "sid_app_" + randomUUID();
            return { scope: { ...scope, sessionId }, sdk: { sessionId, to: recipients, medium: action.medium,
                intent: "Reference app invitation", capabilities: action.medium === "text-chat" ?
                    { data: ["reliable-ordered"] } : { audio: ["opus", "g.711-mu"], ...(action.medium === "voice+video" ? { video: ["vp8"] } : {}) } } };
        }
        scope.sessionId = action.sessionId;
        const session = await conversation.sessions.byId(action.sessionId).refresh(options);
        if (Object.hasOwn(deviceActions, action.type)) return prepareDevice({ journal: this.#journal, role, phone: this.#actor(role).phone, action, scope,
            topologyRevision: session.topologyRevision, items: await this.#topology(role, action.conversationId, options, client),
            own: current.participants.find(p => p.identityId === this.#actor(role).identityId && p.active) ?? fail("app-resync-required") });
        if (Object.hasOwn(consultationActions, action.type)) return prepareConsultation({ journal: this.#journal, role, action, scope,
            topologyRevision: session.topologyRevision, items: await this.#topology(role, action.conversationId, options, client),
            members: name => current.participants.find(p => p.identityId === this.#actor(name).identityId && p.active) ?? fail("app-consultation-unavailable") });
        if (["connection.offer", "connection.update", "connection.end", "stream.subscribe", "stream.unsubscribe"].includes(action.type)) {
            const own = current.participants.find(p => p.identityId === this.#actor(role).identityId && p.active);
            if (!own) fail("app-resync-required");
            const items = await this.#topology(role, action.conversationId, options);
            if (action.type === "connection.offer") {
                const media = action.medium === "voice" ? ["audio"] : ["audio", "video"];
                const present = items.some(v => v.kind === "session_participant" && v.data.session_id === action.sessionId &&
                    v.data.participant_id === own.id && v.data.membership_epoch === own.membershipEpoch && v.data.state === "present");
                if (!sessionAllowsMedia(session.state) || !present || !media.every(v => session.media.includes(v))) fail("invalid-app-request");
                if (items.some(v => v.kind === "connection" && v.data.session_id === action.sessionId &&
                    v.data.participant_id === own.id && v.data.state !== "retired")) fail("invalid-app-request");
                scope.connectionId = "conn_app_" + randomUUID();
                const streams = media.map(kind => ({ id: "stream_app_" + randomUUID(), kind, direction: "sendrecv",
                    codecs: { first: kind === "audio" ? "opus" : "vp8", rest: [] } }));
                return { scope, sdk: { connectionId: scope.connectionId, streams: { first: streams[0], rest: streams.slice(1) } } };
            }
            scope.connectionId = action.connectionId;
            if (!items.some(v => v.kind === "connection" && v.data.connection_id === action.connectionId &&
                v.data.session_id === action.sessionId && v.data.participant_id === own.id && ["ready", "active"].includes(v.data.state))) fail("invalid-app-request");
            const connection = await conversation.sessions.byId(action.sessionId).connections.byId(action.connectionId).refresh(options);
            if (action.type === "connection.end") return { scope, sdk: { reasonCode: 200, reason: "Reference app connection ended" } };
            if (connection.streamRevision === undefined) fail("app-resync-required");
            // Audio selection changes the mix routing on an existing duplex
            // binding. Unsubscribe names remote source Streams, not invented
            // local recvonly bindings. Resolve current visible source records
            // under this same Session; SDK/server admission still authorizes IO.
            const audioSources = () => [...new Set(items.filter(v => v.kind === "stream" &&
                v.data.session_id === action.sessionId && v.data.medium === "audio" && v.data.state !== "ended" &&
                v.data.participant_id !== own.id &&
                items.some(source => source.kind === "connection" && source.data.connection_id === v.data.connection_id &&
                    source.data.session_id === action.sessionId && source.data.participant_id === v.data.participant_id &&
                    ["ready", "active"].includes(source.data.state))).map(v => v.data.stream_id))];
            if (action.type === "stream.unsubscribe") {
                const negotiation = await conversation.sessions.byId(action.sessionId).connections.byId(action.connectionId).media.refresh(options);
                // Native video subscriptions create an exact recvonly binding
                // with the source logical ID. Retire those negotiated incoming
                // bindings, never the local duplex camera publication.
                const streams = action.medium === "video" ? negotiation.streams.filter(v =>
                    v.medium === "video" && v.direction === "recvonly").map(v => v.id) : audioSources();
                if (!streams.length) fail("app-resync-required");
                if (streams.length > 32) fail("app-snapshot-capacity");
                return { scope, sdk: { streams: { first: streams[0], rest: streams.slice(1) }, expectedStreamRevision: negotiation.streamRevision } };
            }
            if (action.type === "stream.subscribe") {
                const identity = this.#recipients(role, [action.peer])[0];
                const peer = current.participants.find(p => p.identityId === identity && p.active);
                if (!peer || !items.some(v => v.kind === "session_participant" && v.data.session_id === action.sessionId &&
                    v.data.participant_id === peer.id && v.data.membership_epoch === peer.membershipEpoch && v.data.state === "present")) fail("invalid-app-request");
                if (!session.media.includes(action.medium)) fail("invalid-app-request");
                if (!items.some(v => v.kind === "connection" &&
                    v.data.session_id === action.sessionId && v.data.participant_id === peer.id &&
                    ["ready", "active"].includes(v.data.state))) fail(action.medium === "audio" ? "app-resync-required" : "invalid-app-request");
                const device = items.find(v => v.kind === "connection" && v.data.session_id === action.sessionId &&
                    v.data.participant_id === peer.id && ["ready", "active"].includes(v.data.state)).data.connection_id;
                const source = items.find(v => v.kind === "stream" && v.data.connection_id === device &&
                    v.data.medium === action.medium && v.data.state !== "ended")?.data.stream_id;
                // A telephone shows no stream here, so one listens to its person. For any
                // other device the stream is named: Connect does not switch a call to a
                // telephone while somebody in it listens to a person as such.
                return { scope, sdk: { selectors: { first: source ? { stream: source } : { participant: peer.id,
                    kinds: { first: action.medium, rest: [] } }, rest: [] }, expectedStreamRevision: connection.streamRevision } };
            }
            let streams = [], revision = connection.streamRevision;
            if (["mute", "unmute"].includes(action.action)) {
                // Snapshot Stream participant_id describes the containing
                // Connection; it does not distinguish its incoming bindings.
                const negotiation = await conversation.sessions.byId(action.sessionId).connections.byId(action.connectionId).media.refresh(options);
                streams = negotiation.streams.filter(v => v.medium === "audio" && ["sendonly", "sendrecv"].includes(v.direction)).map(v => v.id);
                revision = negotiation.streamRevision;
                if (!streams.length) fail("app-resync-required");
            }
            const update = action.action === "hold" ? { action: "hold", direction: "inactive" } :
                ["mute", "unmute"].includes(action.action) ? { action: action.action, streams: { first: streams[0], rest: streams.slice(1) } } : { action: "resume" };
            return { scope, sdk: { update, expectedRevision: revision } };
        }
        return { scope, sdk: action.type === "session.accept" ? { capabilities: session.capabilitiesOffer ?? {},
            expectedTopologyRevision: session.topologyRevision } : { reasonCode: action.type === "session.reject" ? 486 : 200,
            reason: "Reference app decision", expectedTopologyRevision: session.topologyRevision } };
    }
    #restore(client, saved) { return client.operations.restore(savedReference(saved, deviceContinuation(saved) ?? consultationContinuation(this.#journal, saved)), client.operationKinds[kinds[saved.intent.command]]); }
    /** Idempotent by the saved action's ID, so it runs before the action counts
     * as attempted: an interrupted upload can simply be submitted again. */
    async #upload(saved) {
        const { actor, scope, input } = saved.intent;
        return input.request.type !== "file.send" ? null : this.#fileClient(actor)
            .upload(saved.operationId, scope.conversationId, input.sdk.recipients, input.request.file);
    }
    async #submit(client, saved, attachment) {
        const { command, scope, input } = saved.intent, options = { ...this.#options(), operationId: saved.operationId }, sdk = input.sdk;
        if (command === "conversation.create") return client.conversations.create(sdk, options);
        const conversation = client.conversations.byId(scope.conversationId);
        if (attachment) {
            await this.#fileClient(saved.intent.actor).send(saved.operationId, scope.conversationId, { ...sdk, attachment });
            return this.#restore(client, saved);
        }
        if (command === "message.send") return conversation.send(sdk, options);
        if (command === "conversation.participant.add") return conversation.participants.add(sdk, options);
        if (command === "session.invite") return conversation.sessions.invite(sdk, options);
        const session = conversation.sessions.byId(scope.sessionId);
        if (Object.hasOwn(consultationActions, input.request.type)) return submitConsultation({ client, journal: this.#journal, session,
            entry: saved, options, restore: (owner, entry) => this.#restore(owner, entry) });
        if (Object.hasOwn(deviceActions, input.request.type)) return submitDevice({ client, journal: this.#journal, session,
            entry: saved, options, restore: (owner, entry) => this.#restore(owner, entry) });
        if (command === "connection.offer") return session.connections.offer(sdk, options);
        if (command === "connection.end") return session.connections.byId(scope.connectionId).end(sdk, options);
        if (command === "stream.subscribe" || command === "stream.unsubscribe")
            return session.connections.byId(scope.connectionId).streams[command === "stream.subscribe" ? "subscribe" : "unsubscribe"](sdk, options);
        if (command === "connection.update") return session.connections.byId(scope.connectionId).update(sdk.update, sdk.expectedRevision, options);
        return session[({ "session.accept": "accept", "session.reject": "reject", "session.cancel": "cancelInvitation", "session.end": "end" })[command]](sdk, options);
    }
    async #observe(client, saved, operation = this.#restore(client, saved)) {
        const options = this.#options(), reference = operation.referenceJson();
        const snapshot = await operation.status(options);
        this.#journal.observe(saved.operationId, reference, snapshot);
        if (snapshot.state === "completed") {
            const completion = await operation.wait(options);
            this.#journal.observe(saved.operationId, reference, completion.snapshot);
            const value = completion.value, scope = saved.intent.scope;
            const result = saved.intent.command === "conversation.create" ? { conversationId: value.id } :
                saved.intent.command === "message.send" ? { conversationId: scope.conversationId, messageId: value.messageId } :
                saved.intent.command === "conversation.participant.add" ? { conversationId: scope.conversationId } :
                ["session.consult", "session.consult.return", "session.handoff", "operation.cancel"].includes(saved.intent.command) ? scope :
                // The device that took the call has an ID of its own.
                saved.intent.command === "connection.replace" ? { ...scope, movedConnectionId: value.connection.id } :
                saved.intent.command.startsWith("connection.") || saved.intent.command.startsWith("stream.") ?
                    { ...scope, connectionId: value.connection?.id ?? value.id ?? scope.connectionId } :
                { ...scope, sessionId: value.session?.id ?? value.id ?? scope.sessionId };
            this.#journal.rememberResult(saved.operationId, result);
        }
        const current = this.#journal.read(saved.operationId);
        return { operation: this.#journal.progress(saved.intent.actor).find(v => v.operationId === saved.operationId), result: current.result };
    }
    command(role, clientKey, input) {
        this.#actor(role); const action = request(input);
        if (!id(clientKey)) fail("invalid-app-request");
        const key = role + ":" + clientKey, existing = this.#flights.get(key);
        if (existing) { if (!isDeepStrictEqual(existing.action, action)) fail("different-original-intent"); return existing.work; }
        if (this.#flights.size >= 16) fail("app-request-capacity");
        const work = this.#execute(role, clientKey, action).finally(() => this.#flights.delete(key));
        this.#flights.set(key, { action, work }); return work;
    }
    /** The UI saves the returned operation ID before separately asking to
     * submit. This phase performs SDK reads/validation but no mutation. */
    prepareIntent(role, clientKey, input) {
        this.#actor(role); const action = request(input);
        if (!id(clientKey)) fail("invalid-app-request");
        const key = "prepare:" + role + ":" + clientKey, flight = this.#flights.get(key);
        if (flight) { if (!isDeepStrictEqual(flight.action, action)) fail("different-original-intent"); return flight.work; }
        if (this.#flights.size >= 16) fail("app-request-capacity");
        const work = (async () => {
            let saved = this.#journal.lookup(clientKey);
            if (saved && (saved.intent.actor !== role || !isDeepStrictEqual(saved.intent.input.request, action))) fail("different-original-intent");
            if (!saved) {
                const prepared = await steady(() => this.#prepare(role, action)); // only reads
                saved = this.#journal.prepare(clientKey, { actor: role, command: commandFor(action.type),
                    scope: prepared.scope, input: { request: action, sdk: prepared.sdk } });
            }
            this.#restore(this.#clientFor(role, action.type), saved);
            return { operation: this.progress(role).find(value => value.operationId === saved.operationId) };
        })().finally(() => this.#flights.delete(key));
        this.#flights.set(key, { action, work }); return work;
    }
    async #execute(role, clientKey, action) {
        let saved = this.#journal.lookup(clientKey), submitted = false;
        if (saved && (saved.intent.actor !== role || !isDeepStrictEqual(saved.intent.input.request, action))) fail("different-original-intent");
        const client = this.#clientFor(role, action.type);
        if (!saved) {
            const prepared = await steady(() => this.#prepare(role, action)); // only reads
            saved = this.#journal.prepare(clientKey, { actor: role, command: commandFor(action.type),
                scope: prepared.scope, input: { request: action, sdk: prepared.sdk } });
        }
        try {
            this.#restore(client, saved); // Public SDK validates the original reference before dispatch.
            if (saved.phase === "refused") return { operation: this.#journal.progress(role).find(v => v.operationId === saved.operationId), result: null };
            if (saved.phase !== "prepared") return await this.#observe(client, saved);
            const attachment = await this.#upload(saved);
            this.#journal.attempt(saved.operationId);
            const submit = () => this.#submit(client, saved, attachment);
            // Whoever leaves must get out, also while Connect is busy: somebody
            // may be on hold for them. Under its own ID it can only happen once.
            const operation = await (action.type === "connection.end" ? steady(submit, undefined, 20) : submit()); submitted = true;
            return await this.#observe(client, saved, operation);
        } catch (error) {
            this.#onError(error);
            const current = this.#journal.read(saved.operationId);
            if (current.phase === "prepared" && !submitted && error?.certainty === "not-submitted") this.#journal.notSubmitted(saved.operationId);
            if (current.phase === "attempted") {
                if (!submitted && ["not-submitted", "refused"].includes(error?.certainty)) this.#journal.refused(saved.operationId);
                else this.#journal.uncertain(saved.operationId);
            }
            return { error: publicError(error), operation: this.#journal.progress(role).find(v => v.operationId === saved.operationId), result: null };
        }
    }
    async recover(role, operationId) {
        const saved = this.#journal.read(operationId);
        if (saved.intent.actor !== role) fail("unknown-app-operation");
        return this.command(role, saved.clientKey, saved.intent.input.request);
    }
    reconnect(role) {
        this.#actor(role);
        const existing = this.#reconnects.get(role); if (existing) return existing;
        const owned = [role, role + ":phone"].flatMap(name => this.#clients.get(name) ?? []);
        const work = (async () => {
            await this.#media.closeRole(role);
            for (const client of owned) await client.close({ timeoutMs: 5000 });
            this.#clients.delete(role); this.#clients.delete(role + ":phone");
            const actor = this.#actor(role); // Closing the gateway fences replacement after the old owner joins.
            const client = this.#factory(actor); this.#clients.set(role, client);
            const value = await client.capabilities.refresh(this.#options());
            return { transport: value.selectedTransport, features: [...value.features] };
        })().finally(() => this.#reconnects.delete(role));
        this.#reconnects.set(role, work); return work;
    }
    close() {
        if (this.#closing) return this.#closing;
        this.#closed = true;
        const flights = [...this.#flights.values()].map(value => value.work).concat([...this.#reconnects.values()], [...this.#reads.values()].map(value => value.work));
        this.#closing = (async () => {
            await this.#media.close();
            const settled = await Promise.allSettled([...this.#clients.values()].map(client => client.close({ timeoutMs: 5000 })));
            await Promise.allSettled(flights);
            this.#clients.clear();
            if (settled.some(value => value.status === "rejected")) fail("app-cleanup-incomplete");
        })();
        return this.#closing;
    }
}
