// SIMULATED voice assistant: an ordinary second SDK participant with its own
// credential. It answers voice calls addressed to it, and speaks in calls it
// placed because the owner asked it to. It reads only messages that Connect lets
// it read AND the owner selected for this call, plays a marker tone and reports
// what it heard. No model or provider runs, and nothing is transcribed.
import { createHash } from "node:crypto";
import { inspect } from "node:util";
import { marker, rtp, decode } from "../fixtures/pcm.mjs";

const ANSWERED = new Set(["accepted", "ready", "active"]);
const ENDED = new Set(["ended", "failed", "cancelled"]);
const FRAME = 160, FRAME_MS = 20, WAIT_MS = 10000, AUDIBLE = 500;
const fail = code => { const error = Error(code); error.code = code; throw error; };
const pause = (ms, signal) => new Promise(done => {
    if (signal.aborted) { done(); return; }
    const finish = () => { clearTimeout(timer); signal.removeEventListener("abort", finish); done(); };
    const timer = setTimeout(finish, ms); signal.addEventListener("abort", finish, { once: true });
});
/** One stable ID per call and step: answering the same call twice changes nothing. */
const stepId = (sessionId, step) => "assistant_" + createHash("sha256").update(sessionId + "\0" + step).digest("hex").slice(0, 40) + "_" + step;

/** Messages the owner selected that the assistant can itself read right now. */
export function permittedMessages(history, selected) {
    const wanted = new Set(selected);
    return history.filter(message => wanted.has(message.messageId) && message.payload?.content_type === "text/plain");
}
/** What the owner reads afterwards. It claims hearing, never understanding. */
export function outcomeText({ line, heardMs, used, selected, whom = "Your" }) {
    const heard = heardMs > 0 ? `${whom} microphone was heard for ${(heardMs / 1000).toFixed(1)} s.` : "No microphone audio was heard.";
    const context = selected === 0 ? "You shared no messages for this call." :
        `It could use ${used} of ${selected} shared messages.`;
    return `${line}\n${heard} This simulated assistant does not transcribe speech.\n${context}`;
}

export class SimulatedAssistant {
    #client; #reader; #createPacket; #ownerId; #identityId; #permitted; #line; #frequency; #onError;
    #stop = new AbortController(); #calls = new Map(); #running; #closing;
    mode = "simulated";
    constructor({ createClient, createPacket, ownerIdentityId, identityId, permittedContext, line, frequency, onError = () => {} }) {
        if (typeof createClient !== "function" || typeof createPacket !== "function" ||
            typeof permittedContext !== "function" || typeof line !== "string") fail("invalid-app-configuration");
        // Journal reading and the live call never share one client's queue.
        this.#client = createClient(); this.#reader = createClient();
        this.#createPacket = createPacket; this.#ownerId = ownerIdentityId; this.#identityId = identityId;
        this.#permitted = permittedContext; this.#line = line; this.#frequency = frequency; this.#onError = onError;
    }
    [inspect.custom]() { return "SimulatedAssistant(private)"; }
    toJSON() { return { kind: "simulated-assistant" }; }
    #options(timeoutMs = 5000) { return { timeoutMs, signal: this.#stop.signal }; }
    start() { this.#running ??= this.#run(); return this; }
    async #run() {
        const incoming = this.#client.incomingInvitations({ timeoutMs: WAIT_MS, signal: this.#stop.signal });
        try {
            while (!this.#stop.signal.aborted) {
                let next;
                try { next = await incoming.next(); }
                catch (error) {
                    if (this.#stop.signal.aborted) return;
                    // The wait ran out and no invitation was consumed. Wait again.
                    if (error?.kind === "deadline") continue;
                    throw error;
                }
                if (next.done) return;
                this.#answer(next.value);
            }
        } catch (error) { if (!this.#stop.signal.aborted) this.#onError(error, { phase: "assistant-incoming" }); }
        finally { await incoming.close().catch(() => {}); }
    }
    #answer(invitation) { this.#hold(invitation.session.id, () => this.#call(invitation)); }
    /** Speak in a call the assistant placed itself, once somebody answers it. */
    attend(conversationId, sessionId) { this.#hold(sessionId, () => this.#placed(conversationId, sessionId)); }
    #hold(sessionId, call) {
        if (this.#stop.signal.aborted || this.#calls.has(sessionId) || this.#calls.size >= 4) return;
        const work = call().catch(error => {
            if (!this.#stop.signal.aborted) this.#onError(error, { phase: "assistant-call" });
        }).finally(() => this.#calls.delete(sessionId));
        this.#calls.set(sessionId, work);
    }
    async #settle(operation) { return (await operation.wait(this.#options(8000))).value; }
    /** Connect answers 503 while it is changing the very call somebody asks
     * about. The same read, or the same operation under its own ID, may then
     * be asked again. Every other answer stands. */
    async #steady(ask) {
        for (let attempt = 1; ; attempt++) {
            try { return await ask(); }
            catch (error) {
                if (error?.problem?.code !== 503 || attempt === 8) throw error;
                await pause(attempt * 100, this.#stop.signal); this.#stop.signal.throwIfAborted();
            }
        }
    }
    async #call(invitation) {
        const session = invitation.session, sessionId = session.id, conversationId = session.conversationId;
        const conversation = this.#client.conversations.byId(conversationId);
        const mutation = step => ({ ...this.#options(), operationId: stepId(sessionId, step) });
        const [room, current] = await this.#steady(async () => [await conversation.refresh(this.#options()), await session.refresh(this.#options())]);
        const owner = room.participants.find(person => person.identityId === this.#ownerId && person.active);
        const own = room.participants.find(person => person.identityId === this.#identityId && person.active);
        // It takes voice calls from the owner. Anyone else gets a clear refusal.
        if (!owner || !own || invitation.from !== owner.id || invitation.medium !== "voice") {
            await this.#settle(await session.reject({ reasonCode: 488, reason: "This assistant takes voice calls from the owner",
                expectedTopologyRevision: current.topologyRevision }, mutation("decline")));
            return;
        }
        const selected = this.#permitted(sessionId), page = await conversation.history({ limit: 50 }, this.#options());
        const used = permittedMessages(page.messages, selected);
        await this.#settle(await session.accept({ capabilities: invitation.capabilities,
            expectedTopologyRevision: current.topologyRevision }, mutation("accept")));
        const heardMs = await this.#speakIn(conversation, session, room, own);
        await this.#report(conversation, sessionId, owner, { heardMs, used: used.length, selected: selected.length });
    }
    async #placed(conversationId, sessionId) {
        const conversation = this.#client.conversations.byId(conversationId), session = conversation.sessions.byId(sessionId);
        const room = await this.#steady(() => conversation.refresh(this.#options()));
        const owner = room.participants.find(person => person.identityId === this.#ownerId && person.active);
        const own = room.participants.find(person => person.identityId === this.#identityId && person.active);
        if (!owner || !own) fail("invalid-app-request");
        const state = await this.#until(conversationId, sessionId, async () => {
            const { state } = await session.refresh(this.#options()); return ENDED.has(state) || ANSWERED.has(state) ? state : null;
        });
        if (ENDED.has(state)) return;
        const heardMs = await this.#speakIn(conversation, session, room, own, async () => {
            // The owner comes along only once people have been heard in the
            // call. Following it gives them no sound and no part in it.
            const current = await session.refresh(this.#options());
            if (current.state !== "active") return false;
            await this.#settle(await session.inviteParticipants({ to: { first: owner.id, rest: [] }, medium: "voice", intent: current.intent,
                capabilities: current.capabilitiesOffer ?? {}, expectedTopologyRevision: current.topologyRevision },
            { ...this.#options(), operationId: stepId(sessionId, "invite-owner") }));
            return true;
        });
        await this.#report(conversation, sessionId, owner, { heardMs, used: 0, selected: 0, whom: "The other person's" });
    }
    async #speakIn(conversation, session, room, own, once) {
        const sessionId = session.id;
        const connection = await this.#steady(async () => this.#settle(await session.connections.offer({ connectionId: stepId(sessionId, "voice"),
            streams: { first: { id: stepId(sessionId, "audio"), kind: "audio", direction: "sendrecv",
                codecs: { first: "g.711-mu", rest: [] } }, rest: [] } }, { ...this.#options(), operationId: stepId(sessionId, "offer") })));
        const people = new Set(room.participants.filter(person => person.active && person.id !== own.id).map(person => person.id));
        return this.#talk(conversation, connection, sessionId, people, once);
    }
    async #report(conversation, sessionId, owner, facts) {
        await this.#settle(await conversation.send({ messageId: stepId(sessionId, "outcome-message"),
            to: { first: owner.id, rest: [] }, text: outcomeText({ line: this.#line, ...facts }) },
        { ...this.#options(), operationId: stepId(sessionId, "outcome") }));
    }
    /** Speak and listen until the call ends. Returns how long others were heard. */
    async #talk(conversation, connection, sessionId, people, once) {
        const over = new AbortController(), signal = AbortSignal.any([this.#stop.signal, over.signal]);
        const media = connection.media, negotiation = await this.#steady(() => media.refresh(this.#options()));
        const stream = negotiation.streams.find(value => value.medium === "audio" && value.streamLocalId !== undefined);
        const payloadType = stream?.codec?.params?.payload_type;
        if (!Number.isInteger(payloadType)) fail("app-media-unavailable");
        const audio = media.streamById(stream.id);
        let heard = 0;
        const speak = async () => {
            const started = performance.now(), ssrc = (Math.random() * 0xfffffffe + 1) >>> 0;
            for (let frame = 0; !signal.aborted; frame++) {
                await pause(started + frame * FRAME_MS - performance.now(), signal);
                if (signal.aborted) return;
                const timestamp = frame * FRAME;
                await audio.sendRtp(this.#createPacket(frame, rtp(marker(this.#frequency, timestamp),
                    { type: payloadType, sequence: frame & 0xffff, timestamp, ssrc })), { timeoutMs: 1000, signal });
            }
        };
        const listen = async () => {
            while (!signal.aborted) {
                let packet;
                try { packet = await audio.receivePacket({ timeoutMs: WAIT_MS, signal }); }
                catch (error) { if (signal.aborted) return; if (error?.kind === "deadline") continue; throw error; }
                if (packet.kind !== "rtp" || packet.header.payloadType !== payloadType) continue;
                if (packet.payload.some(byte => Math.abs(decode(byte)) > AUDIBLE)) heard += FRAME_MS;
            }
        };
        const follow = this.#follow(conversation.id, sessionId, people, connection, once, signal).finally(() => over.abort());
        // The call's own ending also closes its sound, and after a handoff the
        // assistant may only listen or has left. The journal decides about the rest.
        const quiet = async error => {
            if (signal.aborted) return;
            const state = await this.#steady(() => connection.refresh(this.#options())).then(value => value.state, () => "ended");
            if (!signal.aborted && ["ready", "active"].includes(state) && !error?.certainty) this.#onError(error, { phase: "assistant-media" });
        };
        const sound = Promise.all([speak().catch(quiet), listen().catch(quiet)]);
        await follow.catch(error => { if (!this.#stop.signal.aborted) throw error; }); await sound;
        if (this.#stop.signal.aborted) fail("app-stopped");
        return heard;
    }
    /** Conversation facts say when somebody can be heard and when the call is over. */
    async #follow(conversationId, sessionId, people, connection, once, signal) {
        const session = this.#reader.conversations.byId(conversationId).sessions.byId(sessionId);
        let listening = false, called = !once;
        const listen = async () => {
            const source = await this.#otherAudio(conversationId, sessionId, people);
            if (!source) return false;
            const current = await connection.refresh(this.#options());
            await this.#settle(await connection.streams.subscribe({ selectors: { first: { stream: source }, rest: [] },
                expectedStreamRevision: current.streamRevision }, { ...this.#options(), operationId: stepId(sessionId, "listen") }));
            return true;
        };
        await this.#until(conversationId, sessionId, async () => {
            if (ENDED.has((await session.refresh(this.#options())).state)) return true;
            listening ||= await listen();
            called ||= await once();
            return false;
        }, signal);
    }
    /** Look once, then again after every fact about this call, until look answers. */
    async #until(conversationId, sessionId, look, signal = this.#stop.signal) {
        const events = this.#reader.conversations.byId(conversationId).events({}, { timeoutMs: WAIT_MS, signal });
        try {
            // The baseline is taken before the first look, so nothing falls between.
            await this.#steady(() => events.ready());
            for (;;) {
                const answer = await this.#steady(look); if (answer) return answer;
                let next;
                do {
                    try { next = await this.#steady(() => events.next()); }
                    catch (error) { if (error?.kind !== "deadline" || signal.aborted) throw error; }
                    if (next?.done) fail("app-stopped");
                } while (next?.value.sessionId !== sessionId);
            }
        } finally { await events.close().catch(() => {}); }
    }
    async #otherAudio(conversationId, sessionId, people) {
        const frames = await this.#reader.raw.read({ v: 2, id: "assistant_read_" + crypto.randomUUID(), ts: new Date().toISOString(),
            type: "conversation.get", payload: {}, cid: conversationId }, this.#options());
        const snapshot = frames.map(item => item.value).find(frame => frame.type === "conversation.snapshot")?.payload;
        const usable = new Set((snapshot?.items ?? []).filter(item => item.kind === "connection" && item.data.session_id === sessionId &&
            people.has(item.data.participant_id) && ["ready", "active"].includes(item.data.state)).map(item => item.data.connection_id));
        return (snapshot?.items ?? []).find(item => item.kind === "stream" && usable.has(item.data.connection_id) &&
            item.data.medium === "audio" && item.data.state !== "ended")?.data.stream_id ?? null;
    }
    close() {
        return this.#closing ??= (async () => {
            this.#stop.abort();
            await this.#running; await Promise.allSettled([...this.#calls.values()]);
            const closed = await Promise.allSettled([this.#client, this.#reader].map(client => client.close({ timeoutMs: 5000 })));
            if (closed.some(value => value.status === "rejected")) fail("app-cleanup-incomplete");
        })();
    }
}
