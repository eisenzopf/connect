import { boundDeparture } from "./event_session.js";
import { BrowserDeadline } from "./browser_deadline.js";
import { fields } from "./browser_sdk_sessions.js";
import {
    canonicalJson,
    MAX_ENVELOPE_BYTES,
    jsonObject,
    parseCanonicalJson,
    type Json,
    type JsonObject,
} from "./uctp_json.js";
import { identifier, type Envelope } from "./uctp_wire.js";
import { type BrowserClient, conversationReadOptions, takeBusyRead } from "./browser_client.js";
import { ConnectError } from "./errors.js";
import type { BrowserConversationRecoveryPage } from "./browser_transport_client.js";
import type {
    ConversationId,
    SessionId,
    ConnectionId,
    ParticipantId,
    OperationId,
    SdkId,
} from "./sdk_identity.js";
import type { BrowserSdkRequestOptions } from "./browser_sdk.js";
export type BrowserCursor = SdkId<"cursor">;
export interface BrowserJournalEvent {
    readonly eventId: string;
    readonly cursor: BrowserCursor;
    readonly conversationId: ConversationId;
    readonly sessionId?: SessionId;
    readonly connectionId?: ConnectionId;
    readonly participantId?: ParticipantId;
    readonly operationId?: OperationId;
    readonly audience: readonly {
        readonly participantId: ParticipantId;
        readonly membershipEpoch: number;
    }[];
    readonly kind: string;
    readonly revision: number;
    readonly source: { readonly kind: string; readonly correlationId: string };
    readonly observedAt: number;
    readonly data: Json;
}
export interface BrowserEventStream extends AsyncIterableIterator<BrowserJournalEvent> {
    next(): Promise<IteratorResult<BrowserJournalEvent, undefined>>;
    /** Establish the original authorized baseline without consuming a fact. */
    ready(): Promise<BrowserCursor>;
    close(): Promise<void>;
}
interface Context {
    check(): void;
    read(after: BrowserCursor | undefined, timeoutMs: number): Promise<BrowserConversationRecoveryPage>;
    reserve(retire: () => void): () => void;
    arm(): (cursor: BrowserCursor, signal: AbortSignal) => Promise<void>;
    error(
        kind: "validation" | "cancelled" | "conflict" | "resync-required",
    ): Error;
    translated(error: unknown): Error & { readonly kind?: string };
    bad(): never;
}
export function isBrowserCursor(v: unknown): v is BrowserCursor {
    return (
        typeof v === "string" &&
        v.length > 0 &&
        v.length <= 2048 &&
        /^[A-Za-z0-9._~-]+$/.test(v)
    );
}
const natural = (v: Json) =>
    typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
const text = (v: Json, n: number) =>
    typeof v === "string" &&
    !!v &&
    new TextEncoder().encode(v).length <= n &&
    !/[\x00-\x1f\x7f-\x9f]/u.test(v);
function freeze<T>(v: T): T {
    if (v && typeof v === "object") {
        for (const x of Object.values(v)) freeze(x);
        Object.freeze(v);
    }
    return v;
}
export function journalEvent(
    frame: Envelope,
    cid: ConversationId,
    bad: () => never,
): BrowserJournalEvent {
    const p = frame.payload,
        v = p.data;
    if (
        frame.type !== "conversation.event" ||
        frame.cid !== cid ||
        frame.expected_revision !== undefined ||
        !jsonObject(v) ||
        v.conversation_id !== cid ||
        !identifier(v.event_id) ||
        p.event_id !== v.event_id ||
        !isBrowserCursor(v.cursor) ||
        p.cursor !== v.cursor ||
        !text(v.kind, 128) ||
        p.kind !== v.kind ||
        !natural(v.revision) ||
        p.revision !== v.revision ||
        !Number.isSafeInteger(v.observed_at) ||
        !jsonObject(v.source) ||
        !text(v.source.kind, 128) ||
        !text(v.source.correlation_id, 2048) ||
        !Array.isArray(v.audience) ||
        v.audience.length > 256 ||
        !jsonObject(v.data) ||
        !text(v.data.kind, 128) ||
        !Object.hasOwn(v.data, "data")
    )
        return bad();
    fields(
        v,
        [
            "event_id",
            "cursor",
            "conversation_id",
            "session_id",
            "connection_id",
            "participant_id",
            "operation_id",
            "kind",
            "revision",
            "source",
            "observed_at",
            "audience",
            "data",
        ],
        bad,
    );
    fields(v.source, ["kind", "correlation_id"], bad);
    for (const [name, wire] of [
        ["session_id", "sid"],
        ["connection_id", "connid"],
        ["operation_id", "operation_id"],
    ]) {
        if (
            !(v[name] === null || identifier(v[name])) ||
            frame[wire] !== (v[name] === null ? undefined : v[name])
        )
            return bad();
    }
    if (!(v.participant_id === null || identifier(v.participant_id)))
        return bad();
    const seen = new Set();
    for (const a of v.audience) {
        if (
            !jsonObject(a) ||
            !identifier(a.participant_id) ||
            !natural(a.membership_epoch) ||
            Number(a.membership_epoch) < 1 ||
            seen.has(a.participant_id)
        )
            return bad();
        fields(a, ["participant_id", "membership_epoch"], bad);
        seen.add(a.participant_id);
    }
    if (
        !boundDeparture(
            v.kind,
            v.data,
            cid,
            v.session_id,
            v.connection_id,
            v.participant_id,
            v.revision,
            v.observed_at,
        )
    )
        return bad();
    const body = v.data.data;
    if (jsonObject(body)) {
        if (body.conversation_id !== undefined && body.conversation_id !== cid)
            return bad();
        if (
            jsonObject(body.session) &&
            (body.session.conversation_id !== cid ||
                (v.session_id !== null && body.session.id !== v.session_id))
        )
            return bad();
        for (const field of ["session_id", "connection_id", "operation_id"])
            if (
                body[field] !== undefined &&
                v[field] !== null &&
                body[field] !== v[field]
            )
                return bad();
        const expected =
            body.resource_kind === "conversation"
                ? cid
                : body.resource_kind === "session"
                  ? v.session_id
                  : body.resource_kind === "connection"
                    ? v.connection_id
                    : body.resource_kind === "operation"
                      ? v.operation_id
                      : undefined;
        if (
            expected != null &&
            body.resource_id !== undefined &&
            body.resource_id !== expected
        )
            return bad();
    }
    let data: Json;
    try {
        data = parseCanonicalJson(
            new TextEncoder().encode(canonicalJson(v.data, MAX_ENVELOPE_BYTES)),
            MAX_ENVELOPE_BYTES,
        );
    } catch {
        return bad();
    }
    return freeze({
        eventId: v.event_id,
        cursor: v.cursor,
        conversationId: cid,
        ...(v.session_id === null
            ? {}
            : { sessionId: v.session_id as SessionId }),
        ...(v.connection_id === null
            ? {}
            : { connectionId: v.connection_id as ConnectionId }),
        ...(v.operation_id === null
            ? {}
            : { operationId: v.operation_id as OperationId }),
        ...(v.participant_id === null
            ? {}
            : { participantId: v.participant_id as ParticipantId }),
        audience: v.audience.map((a) => ({
            participantId: (a as JsonObject).participant_id as ParticipantId,
            membershipEpoch: Number((a as JsonObject).membership_epoch),
        })),
        kind: String(v.kind),
        revision: Number(v.revision),
        source: {
            kind: String(v.source.kind),
            correlationId: String(v.source.correlation_id),
        },
        observedAt: Number(v.observed_at),
        data,
    });
}
// A physical peer can own only one lease per Conversation. Share its wake,
// never its data or cursor, between the bounded SDK readers. The server
// expires detached sources without requiring an unsupported unsubscribe.
const leaseSeconds = 10;
type Subscriber = (failure?: unknown) => void;
interface LiveSource {
    id?: string;
    cid: ConversationId;
    peer: BrowserClient;
    after: BrowserCursor;
    readers: Set<Subscriber>;
    event: boolean;
    timer?: ReturnType<typeof setTimeout>;
    leaseUntil?: number;
}
const companion = new Set([
    "session.started",
    "session.ended",
    "session.participant.joined",
    "session.participant.left",
    "conversation.closed",
    "recording.vcon-ready",
    "message.read",
    "message.delivered",
]);
function invalidLease(): never {
    throw new ConnectError("protocol", "Invalid signed journal subscription");
}

/** @internal Only verified frames from the original physical peer enter here. */
export class BrowserEventLeases {
    private readonly live = new Map<ConversationId, LiveSource>();

    // Sample before the finite authorized read. A notification during that
    // read either invalidates this sample or appears in the initial live page.
    arm(peer: BrowserClient, cid: ConversationId) {
        const old = this.live.get(cid);
        if (old && old.peer !== peer)
            this.finish(
                old,
                new ConnectError("cancelled", "Physical subscription retired"),
            );
        const seen = this.live.get(cid);
        return (after: BrowserCursor, signal: AbortSignal) => {
            if (signal.aborted || this.live.get(cid) !== seen)
                return Promise.resolve();
            const source: LiveSource = seen ?? {
                cid,
                peer,
                after,
                readers: new Set(),
                event: false,
            };
            return new Promise<void>((resolve, reject) => {
                const finish: Subscriber = (error) => {
                    signal.removeEventListener("abort", cancel);
                    source.readers.delete(finish);
                    if (!source.readers.size) this.detach(source);
                    if (error === undefined) resolve();
                    else reject(error);
                };
                const cancel = () => finish();
                source.readers.add(finish);
                signal.addEventListener("abort", cancel, { once: true });
                if (!seen) {
                    this.live.set(cid, source);
                    this.subscribe(source);
                }
            });
        };
    }

    // Renewal replaces the physical registration with a fresh signed request
    // from the same authorized position. Never advance from pushed summaries.
    private subscribe(source: LiveSource, retryUntil?: number) {
        if (this.live.get(source.cid) !== source) return;
        source.timer = undefined;
        try {
            const { peer, cid, after } = source;
            if ((peer.authenticationExpiresAt ?? Infinity) <= Date.now())
                throw new ConnectError(
                    "authentication",
                    "Journal credentials expired",
                );
            const until = retryUntil ?? Math.min(
                performance.now() + 2000,
                source.leaseUntil ?? Infinity,
            );
            const timeoutMs = until - performance.now();
            if (timeoutMs < 1)
                throw new ConnectError("resync-required", "Journal lease expired");
            const request = peer.begin(
                "conversation.subscribe",
                { after, live: true, limit: 1, lease_seconds: leaseSeconds },
                { cid },
                conversationReadOptions(timeoutMs),
            );
            source.id = request.id;
            source.event = false;
            void request.response.then(
                (frames) => {
                    if (performance.now() >= until) {
                        this.finish(source, new ConnectError("resync-required", "Journal lease expired"));
                        return;
                    }
                    for (const frame of frames) this.receive(source, frame);
                },
                (error) => {
                    if (this.live.get(cid) !== source || source.id !== request.id) return;
                    if (source.leaseUntil === until && error instanceof ConnectError && error.code === "timeout") {
                        this.finish(source, new ConnectError("resync-required", "Journal lease expired"));
                        return;
                    }
                    if (retryUntil === undefined && takeBusyRead(error)) {
                        this.subscribe(source, until);
                        return;
                    }
                    this.finish(source, error);
                },
            );
        } catch (error) {
            this.finish(source, error);
        }
    }

    frame(peer: BrowserClient, frame: Envelope) {
        if (frame.in_reply_to === undefined) return;
        for (const source of this.live.values()) {
            if (source.peer === peer && source.id === frame.in_reply_to) {
                this.receive(source, frame);
                return;
            }
        }
    }

    private receive(source: LiveSource, frame: Envelope) {
        if (this.live.get(source.cid) !== source) return;
        try {
            if (frame.cid !== source.cid || frame.in_reply_to !== source.id)
                invalidLease();
            if (
                frame.type === "conversation.snapshot" ||
                frame.type === "error"
            )
                throw new ConnectError(
                    "resync-required",
                    "Journal subscription lost",
                );
            if (frame.type === "conversation.event") {
                if (source.event) invalidLease();
                journalEvent(frame, source.cid, invalidLease);
                source.event = true;
                return;
            }
            if (companion.has(frame.type)) return;
            const details = frame.payload.details;
            if (
                frame.type !== "ack" ||
                frame.sid !== undefined ||
                frame.connid !== undefined ||
                frame.operation_id !== undefined ||
                frame.expected_revision !== undefined ||
                !jsonObject(details)
            )
                invalidLease();
            if (details.resync_required === true || details.live === false)
                throw new ConnectError(
                    "resync-required",
                    "Journal subscription lost",
                );
            if (
                details.live !== true ||
                details.resync_required !== false ||
                !isBrowserCursor(details.cursor) ||
                typeof details.has_more !== "boolean" ||
                typeof details.lease !== "string" ||
                !/^[!-~]{1,2048}$/.test(details.lease) ||
                !Number.isSafeInteger(details.expires_at)
            )
                invalidLease();
            const expiry = Number(details.expires_at) * 1000;
            const remaining = expiry - Date.now();
            if (remaining > (leaseSeconds + 1) * 1000) invalidLease();
            if (remaining <= 0)
                throw new ConnectError(
                    "resync-required",
                    "Journal lease expired",
                );
            if (source.event) {
                // No pushed payload crosses the SDK boundary. Read under
                // current authority from each reader's last delivered cursor.
                this.finish(source);
            } else {
                // Only the initial signed summary can be empty. A second
                // empty batch or continuation with no event signals a gap.
                if (details.has_more || source.timer !== undefined)
                    throw new ConnectError(
                        "resync-required",
                        "Missing journal event",
                    );
                const authority =
                    source.peer.authenticationExpiresAt ?? Infinity;
                if (authority <= Date.now())
                    throw new ConnectError(
                        "authentication",
                        "Journal credentials expired",
                    );
                // Like the Rust reader, allow 500ms for the next signed lease.
                // A very short grant must not cause an immediate retry loop.
                if (authority <= expiry) {
                    source.timer = setTimeout(
                        () =>
                            this.finish(
                                source,
                                new ConnectError(
                                    "authentication",
                                    "Journal credentials expired",
                                ),
                            ),
                        authority - Date.now(),
                    );
                } else {
                    source.leaseUntil = performance.now() + remaining;
                    source.timer = setTimeout(
                        () => this.subscribe(source),
                        remaining > 1000 ? remaining - 500 : remaining,
                    );
                }
            }
        } catch (error) {
            this.finish(source, error);
        }
    }

    private detach(source: LiveSource) {
        if (this.live.get(source.cid) !== source) return;
        this.live.delete(source.cid);
        clearTimeout(source.timer);
    }
    private finish(source: LiveSource, failure?: unknown) {
        this.detach(source);
        if (
            failure instanceof ConnectError &&
            failure.code === "refused" &&
            failure.problem?.code === 409 &&
            failure.problem.category === "state" &&
            failure.problem.reason === "resync_required"
        )
            failure = new ConnectError(
                "resync-required",
                "Journal subscription lost",
            );
        for (const reader of source.readers) reader(failure);
    }
}

export function createBrowserEvents(
    cid: ConversationId,
    input: { readonly after?: BrowserCursor },
    options: BrowserSdkRequestOptions,
    ctx: Context,
): BrowserEventStream {
    const invalid = () => {
        throw ctx.error("validation");
    };
    fields(input, ["after"], invalid);
    if (
        !options ||
        !Number.isFinite(options.timeoutMs) ||
        options.timeoutMs < 1 ||
        options.timeoutMs > 60000 ||
        (input.after !== undefined && !isBrowserCursor(input.after))
    )
        invalid();
    const timeout = options.timeoutMs,
        caller = options.signal,
        stopped = new AbortController();
    let after = input.after,
        baseline: BrowserCursor | undefined,
        flight: Promise<BrowserConversationRecoveryPage> | undefined,
        closed = false,
        retired = false,
        busy = false,
        released = false;
    const signal = AbortSignal.any([
        stopped.signal,
        ...(caller ? [caller] : []),
    ]);
    const release = ctx.reserve(() => {
        retired = true;
        stopped.abort();
        cleanup();
    });
    signal.addEventListener("abort", cleanup, { once: true });
    if (signal.aborted) cleanup();
    function cleanup() {
        if (signal.aborted && !flight && !released) {
            released = true;
            release();
        }
    }
    const check = () => {
        ctx.check();
        if (retired) throw ctx.error("cancelled");
    };
    const wait = async (
        budget: BrowserDeadline,
        work: Promise<BrowserConversationRecoveryPage>,
    ) => budget.run(() => work, signal);
    async function read(
        budget: BrowserDeadline,
        position?: BrowserCursor,
        repeated = false,
    ): Promise<BrowserConversationRecoveryPage> {
        check();
        const previous = flight;
        if (previous) {
            await budget.run(
                () =>
                    previous.then(
                        () => {},
                        () => {},
                    ),
                signal,
            );
            check();
        }
        budget.remaining();
        if (signal.aborted) throw ctx.error("cancelled");
        const work = ctx.read(position, repeated ? Math.min(2000, budget.remaining()) : 2000);
        flight = work;
        const done = () => {
            if (flight === work) flight = undefined;
            cleanup();
        };
        void work.then(done, done);
        let page;
        try {
            page = await wait(budget, work);
        } catch (error) {
            if (!repeated && takeBusyRead(error)) return read(budget, position, true);
            throw error;
        }
        check();
        budget.remaining();
        if (signal.aborted) throw ctx.error("cancelled");
        return page;
    }
    function validate(page: BrowserConversationRecoveryPage) {
        check();
        if (
            page.conversationId !== cid ||
            !isBrowserCursor(page.cursor) ||
            page.frames.length > 1
        )
            ctx.bad();
        if (page.kind === "snapshot") throw ctx.error("resync-required");
        const events = page.frames.map((frame) =>
            journalEvent(frame, cid, ctx.bad),
        );
        return events;
    }
    async function initialize(budget: BrowserDeadline) {
        if (baseline !== undefined) return baseline;
        const page = await read(budget, after);
        if (after === undefined) {
            if (page.kind !== "snapshot" || !isBrowserCursor(page.cursor))
                ctx.bad();
            after = page.cursor;
        } else validate(page);
        baseline = after;
        return baseline;
    }
    async function run<T>(
        work: (budget: BrowserDeadline) => Promise<T>,
        commit?: (value: T) => void,
    ): Promise<T> {
        if (busy) throw ctx.error("conflict");
        busy = true;
        try {
            check();
            if (signal.aborted) throw ctx.error("cancelled");
            const budget = new BrowserDeadline(timeout);
            const value = await work(budget);
            check();
            budget.remaining();
            if (signal.aborted) throw ctx.error("cancelled");
            commit?.(value);
            return value;
        } catch (error) {
            const failure = ctx.translated(error);
            // The peer's end aborts this read. Only a caller cancels.
            if (retired && !caller?.aborted && failure.kind === "cancelled") {
                try {
                    ctx.check();
                } catch (cause) {
                    const ended = ctx.translated(cause);
                    if (ended.kind !== "cancelled") throw ended;
                }
            }
            throw failure;
        } finally {
            busy = false;
            cleanup();
        }
    }
    const reader: BrowserEventStream = {
        [Symbol.asyncIterator]() {
            return reader;
        },
        ready() {
            return run(initialize);
        },
        async next() {
            if (closed) return { done: true, value: undefined };
            try {
                return await run(
                    async (budget) => {
                        await initialize(budget);
                        let position = after!;
                        for (;;) {
                            const park = ctx.arm();
                            const page = await read(budget, position),
                                events = validate(page);
                            if (events.length) {
                                const value = events[0];
                                return { done: false as const, value };
                            }
                            if (page.hasMore && page.cursor === position)
                                ctx.bad();
                            position = page.cursor as BrowserCursor;
                            if (page.hasMore) continue;
                            const pending = new AbortController();
                            try {
                                await budget.run(
                                    () => park(position, pending.signal),
                                    signal,
                                );
                            } finally {
                                pending.abort();
                            }
                        }
                    },
                    (outcome) => {
                        after = outcome.value.cursor;
                    },
                );
            } catch (error) {
                if (closed) return { done: true, value: undefined };
                throw error;
            }
        },
        async close() {
            closed = true;
            stopped.abort();
            cleanup();
        },
        async return() {
            await reader.close();
            return { done: true, value: undefined };
        },
    };
    return reader;
}
