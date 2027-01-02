import { ConnectError } from "./errors.js";
import { BrowserDeadline } from "./browser_deadline.js";
import { BrowserTasks } from "./browser_tasks.js";
import {
    canonicalJson,
    jsonObject,
    parseCanonicalJson,
    type Json,
} from "./uctp_json.js";
import { identifier } from "./uctp_wire.js";
import type {
    ConversationId,
    MessageId,
    ParticipantId,
} from "./sdk_identity.js";
import { applicationProblem,
    knownApplicationProblem } from "./application_problems.js";
import type {
    ApplicationByteAddress,
    ApplicationBytes,
    ApplicationOperationBody,
} from "./application_functions.js";
export interface BrowserApplicationReadOptions {
    readonly url: string;
    readonly transport: "http-json";
    readonly identityId: string;
    readonly deviceId: string;
    readonly browserOrigin: string;
    readonly credential: string;
    readonly expiresAt: number;
}
export interface BrowserApplicationReadContext {
    readonly signal: AbortSignal;
    readonly timeoutMs: number;
    readonly identityId: string;
    readonly deviceId: string;
    readonly physicalEpoch: number;
}
export type BrowserApplicationReadResolver = (
    context: BrowserApplicationReadContext,
) => Promise<BrowserApplicationReadOptions>;
export interface BrowserDeliveryObservation {
    readonly participantId: ParticipantId;
    readonly membershipEpoch: number;
    readonly channel: string;
    readonly deliveryId: string;
    readonly state:
        "queued" | "accepted" | "delivered" | "read" | "failed" | "unknown";
    readonly provenance:
        | "journal"
        | "client_reported"
        | "provider_observation"
        | "provider_state"
        | "local_attempt";
    readonly observedAt: number;
}
function fail(code = "protocol"): never {
    throw new ConnectError(code, "Application receipt read refused");
}
const closed = (v: Json, names: readonly string[]) =>
    jsonObject(v) &&
    Object.keys(v).length === names.length &&
    names.every((k) => Object.hasOwn(v, k));
const natural = (v: Json) =>
    typeof v === "number" && Number.isSafeInteger(v) && v >= 0;
const graphic = (v: Json, max: number) =>
    typeof v === "string" &&
    v.length > 0 &&
    v.length <= max &&
    /^[\x21-\x7e]+$/.test(v);
export function applicationReadOrigin(value: string): string {
    let url: URL;
    try {
        url = new URL(value);
    } catch {
        return fail("invalid-request");
    }
    if (
        typeof value !== "string" ||
        value.length > 2048 ||
        url.protocol !== "https:" ||
        url.origin !== value ||
        url.username ||
        url.password ||
        url.port === "0"
    )
        fail("invalid-request");
    return value;
}
/** What `GET /v2/discovery` states. It is configuration, not a grant. */
export interface BrowserTransportDiscovery {
    readonly profile: "connect/2";
    readonly max_control_envelope_bytes: number;
    readonly max_physical_peers: number;
    readonly webtransport?: {
        readonly url: string;
        readonly origin_required: true;
        readonly datagrams: "per-session";
    } | null;
    readonly websocket?: {
        readonly url: string;
        readonly origin_required: true;
    } | null;
}
/** Independently disposable HTTPS reads. No canonical credential or framing is reused. */
export class BrowserApplicationReads {
    readonly #cleanup = new BrowserTasks();
    readonly #active = new Map<AbortController, Promise<void>>();
    constructor(
        readonly resolve: BrowserApplicationReadResolver | undefined,
        readonly identityId: string,
        readonly deviceId: string,
    ) {}
    async retire(): Promise<void> {
        for (const read of this.#active.keys()) read.abort();
        await Promise.all(this.#active.values());
        await this.#cleanup.join();
    }
    /** Ask the page for this device's short-lived application sign-in and
     * check it. Shared by the receipt read and the named functions. */
    async sign(
        signal: AbortSignal,
        budget: BrowserDeadline,
        physicalEpoch: number,
        check: () => void,
    ): Promise<{
        readonly profile: BrowserApplicationReadOptions;
        readonly authorized: () => void;
    }> {
        check();
        const supplied = await this.resolve!(
            Object.freeze({
                signal,
                timeoutMs: budget.remaining(),
                identityId: this.identityId,
                deviceId: this.deviceId,
                physicalEpoch,
            }),
        );
        check();
        if (!supplied || typeof supplied !== "object")
            fail("invalid-request");
        const profile = {
            url: supplied.url,
            transport: supplied.transport,
            identityId: supplied.identityId,
            deviceId: supplied.deviceId,
            browserOrigin: supplied.browserOrigin,
            credential: supplied.credential,
            expiresAt: supplied.expiresAt,
        };
        applicationReadOrigin(profile.url);
        if (
            profile.transport !== "http-json" ||
            profile.identityId !== this.identityId ||
            profile.deviceId !== this.deviceId ||
            globalThis.isSecureContext !== true ||
            profile.browserOrigin !== globalThis.location?.origin ||
            !graphic(profile.credential, 256) ||
            !Number.isSafeInteger(profile.expiresAt)
        )
            fail("invalid-request");
        const authorized = () => {
            check();
            if (profile.expiresAt <= Date.now() / 1000)
                fail("authentication");
        };
        return { profile, authorized };
    }
    /** One request under the page's sign-in, for the named functions. The
     * answer is read whole within the caller's time and at most 2 MiB. */
    async #once<T>(
        options: { timeoutMs: number; signal?: AbortSignal },
        physicalEpoch: number,
        current: () => void,
        send: (
            origin: string,
        ) => { readonly path: string; readonly init: RequestInit },
        decode: (response: Response, body: Uint8Array) => T,
        sending?: () => void,
    ): Promise<T> {
        if (
            !options ||
            !Number.isFinite(options.timeoutMs) ||
            options.timeoutMs < 1 ||
            options.timeoutMs > 60000
        )
            fail("invalid-request");
        current();
        if (!this.resolve) fail("unsupported");
        if (this.#active.size >= 8) fail("conflict");
        const controller = new AbortController(),
            signal = AbortSignal.any([
                controller.signal,
                ...(options.signal ? [options.signal] : []),
            ]),
            budget = new BrowserDeadline(options.timeoutMs);
        let finished!: () => void;
        this.#active.set(
            controller,
            new Promise<void>((resolve) => {
                finished = resolve;
            }),
        );
        const check = () => {
            current();
            budget.remaining();
            if (signal.aborted) fail("cancelled");
        };
        try {
            return await budget.run(async () => {
                const { profile, authorized } = await this.sign(
                    signal,
                    budget,
                    physicalEpoch,
                    check,
                );
                authorized();
                const request = send(profile.url);
                const headers = new Headers(request.init.headers);
                headers.set("Authorization", "Bearer " + profile.credential);
                // From here on the server may have the request.
                sending?.();
                const response = await this.#cleanup.track(
                    fetch(profile.url + request.path, {
                        ...request.init,
                        headers,
                        credentials: "omit",
                        redirect: "error",
                        cache: "no-store",
                        referrerPolicy: "no-referrer",
                        signal,
                    }),
                );
                try {
                    authorized();
                    if (
                        response.redirected ||
                        !response.body ||
                        (response.status >= 300 && response.status < 400)
                    )
                        fail();
                    const reader = response.body.getReader(),
                        chunks: Uint8Array[] = [];
                    let cancelling: Promise<void> | undefined;
                    const cancelBody = () => {
                        cancelling ??= this.#cleanup.track(
                            reader.cancel().finally(() => reader.releaseLock()),
                        );
                    };
                    signal.addEventListener("abort", cancelBody, {
                        once: true,
                    });
                    if (signal.aborted) cancelBody();
                    let size = 0;
                    try {
                        for (;;) {
                            const next = await reader.read();
                            authorized();
                            if (next.done) break;
                            size += next.value.length;
                            if (size > 2 * 1024 * 1024) fail();
                            chunks.push(next.value);
                        }
                    } finally {
                        signal.removeEventListener("abort", cancelBody);
                        cancelBody();
                    }
                    const bytes = new Uint8Array(size);
                    let offset = 0;
                    for (const chunk of chunks) {
                        bytes.set(chunk, offset);
                        offset += chunk.length;
                    }
                    return decode(response, bytes);
                } finally {
                    if (response.body && !response.body.locked)
                        this.#cleanup.track(response.body.cancel());
                }
            }, signal);
        } catch (error) {
            if (error instanceof ConnectError) throw error;
            throw new ConnectError(
                "transport-uncertain",
                "Application service unavailable",
            );
        } finally {
            controller.abort();
            this.#active.delete(controller);
            finished();
        }
    }
    /** The server's JSON answer: its outcome, or its refusal as the public
     * problem of the shared table. The refusal's text is not kept. */
    #outcome(response: Response, body: Uint8Array): Json {
        // A body the server could not read as its request type is refused
        // by its framework before any handler runs, in plain text: nothing
        // was done. Only the fact is kept, as the public invalid request.
        const json =
            response.headers.get("content-type")?.split(";", 1)[0].trim() ===
            "application/json";
        // A body over the server's size limit is refused before any handler,
        // without a problem object: the public `payload-too-large`, as the
        // Rust and Python packages report it.
        if (response.status === 413 && !json)
            throw new ConnectError(
                "refused",
                "Application request refused",
                applicationProblem("payload-too-large"),
                response.status,
            );
        if (
            (response.status === 400 ||
                response.status === 415 ||
                response.status === 422) &&
            response.headers.get("content-type")?.split(";", 1)[0].trim() !==
                "application/json"
        )
            throw new ConnectError(
                "refused",
                "Application request refused",
                applicationProblem("invalid-request"),
                response.status,
            );
        const value = parseCanonicalJson(body, 2 * 1024 * 1024);
        if (
            !jsonObject(value) ||
            !closed(value, ["profile", "result"]) ||
            value.profile !== "connect-control/1" ||
            !jsonObject(value.result)
        )
            fail();
        const result = value.result;
        if (Object.hasOwn(result, "Err")) {
            if (
                !closed(result, ["Err"]) ||
                !jsonObject(result.Err) ||
                typeof result.Err.code !== "string" ||
                typeof result.Err.message !== "string"
            )
                fail();
            // A name the shared table does not hold is not reported as an
            // internal error of the server: the answer is not understood.
            const problem = knownApplicationProblem(result.Err.code);
            if (!problem) fail();
            throw new ConnectError(
                "refused",
                "Application request refused",
                problem,
                response.status,
            );
        }
        if (
            response.status !== 200 ||
            !closed(result, ["Ok"]) ||
            !jsonObject(result.Ok) ||
            !closed(result.Ok, ["kind", "data"])
        )
            fail();
        return result.Ok;
    }
    /** One `GET /v2/discovery`: the transports this deployment offers, as the
     * server states them. The answer installs no trust and grants nothing. */
    discovery(
        options: { timeoutMs: number; signal?: AbortSignal },
        physicalEpoch: number,
        current: () => void,
    ): Promise<BrowserTransportDiscovery> {
        return this.#once(
            options,
            physicalEpoch,
            current,
            () => ({ path: "/v2/discovery", init: { method: "GET" } }),
            (response, bytes) => {
                if (bytes.byteLength > 8192) fail();
                const value = parseCanonicalJson(bytes, 8192);
                if (!jsonObject(value)) fail();
                if (response.status !== 200) {
                    const problem = value.problem;
                    if (
                        response.status < 400 ||
                        !closed(value, ["profile", "problem"]) ||
                        value.profile !== "connect/2" ||
                        !jsonObject(problem) ||
                        !closed(problem, ["code", "category", "reason"]) ||
                        !natural(problem.code) ||
                        typeof problem.category !== "string" ||
                        typeof problem.reason !== "string" ||
                        !/^[a-z_]{1,64}$/.test(problem.category) ||
                        !/^[a-z_]{1,64}$/.test(problem.reason)
                    )
                        fail();
                    throw new ConnectError(
                        "refused",
                        "Application request refused",
                        Object.freeze({
                            code: problem.code as number,
                            category: problem.category as string,
                            reason: problem.reason as string,
                        }),
                        response.status,
                    );
                }
                const endpoint = (v: Json | undefined, scheme: string, names: readonly string[]) => {
                    if (v === undefined || v === null) return true;
                    if (
                        !closed(v, names) ||
                        !jsonObject(v) ||
                        v.origin_required !== true ||
                        !graphic(v.url, 2048) ||
                        !URL.canParse(v.url as string)
                    )
                        return false;
                    const url = new URL(v.url as string);
                    return (
                        url.protocol === scheme &&
                        !!url.hostname &&
                        !url.username &&
                        !url.password &&
                        !url.search &&
                        !url.hash &&
                        url.port !== "0"
                    );
                };
                const known = [
                    "profile",
                    "max_control_envelope_bytes",
                    "max_physical_peers",
                    "webtransport",
                    "websocket",
                ];
                const wt = value.webtransport;
                if (
                    !Object.keys(value).every((k) => known.includes(k)) ||
                    value.profile !== "connect/2" ||
                    !natural(value.max_control_envelope_bytes) ||
                    (value.max_control_envelope_bytes as number) < 1 ||
                    (value.max_control_envelope_bytes as number) > 1048576 ||
                    !natural(value.max_physical_peers) ||
                    (value.max_physical_peers as number) < 1 ||
                    (value.max_physical_peers as number) > 1024 ||
                    !endpoint(wt, "https:", ["url", "origin_required", "datagrams"]) ||
                    (jsonObject(wt) && wt.datagrams !== "per-session") ||
                    !endpoint(value.websocket, "wss:", ["url", "origin_required"])
                )
                    fail();
                return value as unknown as BrowserTransportDiscovery;
            },
        );
    }
    /** One `POST /v1/operations`. Answers the outcome `{kind, data}`. */
    operation(
        body: ApplicationOperationBody,
        options: { timeoutMs: number; signal?: AbortSignal },
        physicalEpoch: number,
        current: () => void,
        sending?: () => void,
    ): Promise<Json> {
        let text: string;
        try {
            // No bound of the SDK lies below the server's own: an append
            // carries a chunk of up to 1 MiB in base64 beside its other
            // fields, every other operation is at most 64 KiB.
            const op = (body as { op?: unknown }).op;
            text = canonicalJson(
                body as Json,
                op === "artifact_append" || op === "artifact_link_append"
                    ? 1_414_488
                    : 65536,
            );
        } catch {
            return Promise.reject(
                new ConnectError("invalid-request", "Operation refused"),
            );
        }
        return this.#once(
            options,
            physicalEpoch,
            current,
            () => ({
                path: "/v1/operations",
                init: {
                    method: "POST",
                    headers: { "Content-Type": "application/json" },
                    body: text,
                },
            }),
            (response, bytes) => this.#outcome(response, bytes),
            sending,
        );
    }
    /** The address of a file's bytes. A link's path must be this file's own
     * path with one token; it is never kept, printed or put into an error. */
    #bytesPath(address: ApplicationByteAddress, query: URLSearchParams): string {
        const file = `/v1/conversations/${encodeURIComponent(address.conversationId)}/artifacts/${encodeURIComponent(address.fileId)}`;
        if (!identifier(address.conversationId) || !identifier(address.fileId))
            fail("invalid-request");
        if (address.link === undefined) return `${file}?${query}`;
        const path = address.link.path;
        if (
            address.link.conversation_id !== address.conversationId ||
            address.link.artifact_id !== address.fileId ||
            typeof path !== "string" ||
            // The server reads a link of at most 8192 characters.
            path.length > 8192 ||
            !path.startsWith(file + "/links/") ||
            !/^[A-Za-z0-9._~-]+$/.test(
                path.slice(file.length + "/links/".length),
            )
        )
            fail("invalid-request");
        return `${path}?${query}`;
    }
    download(
        address: ApplicationByteAddress & { readonly limit: number },
        options: { timeoutMs: number; signal?: AbortSignal },
        physicalEpoch: number,
        current: () => void,
    ): Promise<ApplicationBytes> {
        return this.#once(
            options,
            physicalEpoch,
            current,
            () => ({
                path: this.#bytesPath(
                    address,
                    new URLSearchParams({
                        offset: String(address.offset),
                        limit: String(address.limit),
                    }),
                ),
                init: { method: "GET" },
            }),
            (response, bytes) => {
                if (response.status !== 200) {
                    this.#outcome(response, bytes);
                    return fail();
                }
                const offset = Number(response.headers.get("x-connect-offset")),
                    eof = response.headers.get("x-connect-eof");
                if (
                    !Number.isSafeInteger(offset) ||
                    offset !== address.offset ||
                    (eof !== "true" && eof !== "false") ||
                    response.headers.get("content-type")?.split(";", 1)[0] !==
                        "application/octet-stream" ||
                    bytes.byteLength > address.limit
                )
                    fail();
                return Object.freeze({
                    data: bytes,
                    offset,
                    eof: eof === "true",
                });
            },
        );
    }
    upload(
        address: ApplicationByteAddress & {
            readonly data: Uint8Array;
            readonly requestId: string;
        },
        options: { timeoutMs: number; signal?: AbortSignal },
        physicalEpoch: number,
        current: () => void,
        sending?: () => void,
    ): Promise<Json> {
        const data = Uint8Array.from(address.data);
        return this.#once(
            options,
            physicalEpoch,
            current,
            () => ({
                path: this.#bytesPath(
                    address,
                    new URLSearchParams({
                        request_id: address.requestId,
                        offset: String(address.offset),
                    }),
                ),
                init: {
                    method: "PUT",
                    headers: { "Content-Type": "application/octet-stream" },
                    body: data.buffer,
                },
            }),
            (response, bytes) => this.#outcome(response, bytes),
            sending,
        );
    }
    async receipts(
        cid: ConversationId,
        mid: MessageId,
        options: { timeoutMs: number; signal?: AbortSignal },
        physicalEpoch: number,
        current: () => void,
    ): Promise<readonly BrowserDeliveryObservation[]> {
        if (
            !identifier(cid) ||
            !identifier(mid) ||
            !options ||
            !Number.isFinite(options.timeoutMs) ||
            options.timeoutMs < 1 ||
            options.timeoutMs > 60000
        )
            fail("invalid-request");
        current();
        if (!this.resolve) fail("unsupported");
        if (this.#active.size >= 8) fail("conflict");
        const controller = new AbortController(),
            signal = AbortSignal.any([
                controller.signal,
                ...(options.signal ? [options.signal] : []),
            ]),
            budget = new BrowserDeadline(options.timeoutMs);
        let finished!: () => void;
        this.#active.set(
            controller,
            new Promise<void>((resolve) => {
                finished = resolve;
            }),
        );
        const check = () => {
            current();
            budget.remaining();
            if (signal.aborted) fail("cancelled");
        };
        try {
            return await budget.run(async () => {
                const { profile, authorized } = await this.sign(
                    signal,
                    budget,
                    physicalEpoch,
                    check,
                );
                const observations: BrowserDeliveryObservation[] = [],
                    groups = new Set<string>(),
                    cursors = new Set<string>();
                let after: string | null = null,
                    total = 0;
                for (let page = 0; page < 64; page++) {
                    authorized();
                    const response = await this.#cleanup.track(
                        fetch(profile.url + "/v1/operations", {
                            method: "POST",
                            headers: {
                                "Content-Type": "application/json",
                                Authorization: "Bearer " + profile.credential,
                            },
                            body: canonicalJson({
                                op: "message_receipts",
                                conversation_id: cid,
                                message_id: mid,
                                after,
                                limit: 100,
                            }),
                            credentials: "omit",
                            redirect: "error",
                            cache: "no-store",
                            referrerPolicy: "no-referrer",
                            signal,
                        }),
                    );
                    try {
                        authorized();
                        if (
                            response.redirected ||
                            !response.body ||
                            (response.status >= 300 && response.status < 400)
                        )
                            fail();
                        const length = response.headers.get("content-length");
                        if (
                            length !== null &&
                            (!/^\d+$/.test(length) ||
                                Number(length) > 2 * 1024 * 1024 - total)
                        )
                            fail();
                        const reader = response.body.getReader(),
                            chunks: Uint8Array[] = [];
                        let cancelling: Promise<void> | undefined;
                        const cancelBody = () => {
                            cancelling ??= this.#cleanup.track(
                                reader
                                    .cancel()
                                    .finally(() => reader.releaseLock()),
                            );
                        };
                        signal.addEventListener("abort", cancelBody, {
                            once: true,
                        });
                        if (signal.aborted) cancelBody();
                        let size = 0;
                        try {
                            for (;;) {
                                const next = await reader.read();
                                authorized();
                                if (next.done) break;
                                size += next.value.length;
                                total += next.value.length;
                                if (total > 2 * 1024 * 1024) fail();
                                chunks.push(next.value);
                            }
                        } finally {
                            signal.removeEventListener("abort", cancelBody);
                            cancelBody();
                        }
                        const bytes = new Uint8Array(size);
                        let offset = 0;
                        for (const chunk of chunks) {
                            bytes.set(chunk, offset);
                            offset += chunk.length;
                        }
                        const value = parseCanonicalJson(
                            bytes,
                            2 * 1024 * 1024,
                        );
                        if (
                            !closed(value, ["profile", "result"]) ||
                            !jsonObject(value) ||
                            value.profile !== "connect-control/1" ||
                            !jsonObject(value.result)
                        )
                            fail();
                        const result = value.result;
                        if (Object.hasOwn(result, "Err")) {
                            if (
                                !closed(result, ["Err"]) ||
                                !jsonObject(result.Err) ||
                                !closed(result.Err, ["code", "message"]) ||
                                typeof result.Err.code !== "string" ||
                                typeof result.Err.message !== "string"
                            )
                                fail();
                            if (
                                (response.status === 401 ||
                                    response.status === 403) &&
                                ["unauthorized", "forbidden"].includes(
                                    result.Err.code,
                                )
                            )
                                throw new ConnectError(
                                    result.Err.code,
                                    "Application receipt authority refused",
                                    undefined,
                                    response.status,
                                );
                            fail();
                        }
                        if (
                            response.status !== 200 ||
                            !closed(result, ["Ok"]) ||
                            !jsonObject(result.Ok) ||
                            !closed(result.Ok, ["kind", "data"]) ||
                            result.Ok.kind !== "message_receipts" ||
                            !jsonObject(result.Ok.data) ||
                            !closed(result.Ok.data, ["receipts", "next"])
                        )
                            fail();
                        const data = result.Ok.data;
                        if (
                            !Array.isArray(data.receipts) ||
                            data.receipts.length > 100
                        )
                            fail();
                        for (const row of data.receipts) {
                            if (
                                !jsonObject(row) ||
                                !closed(row, [
                                    "conversation_id",
                                    "message_id",
                                    "participant_id",
                                    "membership_epoch",
                                    "channel",
                                    "delivery_id",
                                    "state",
                                    "provenance",
                                    "observed_at",
                                ]) ||
                                row.conversation_id !== cid ||
                                row.message_id !== mid ||
                                !identifier(row.participant_id) ||
                                !natural(row.membership_epoch) ||
                                Number(row.membership_epoch) < 1 ||
                                !graphic(row.channel, 64) ||
                                !graphic(row.delivery_id, 512) ||
                                !natural(row.observed_at) ||
                                ![
                                    "queued",
                                    "accepted",
                                    "delivered",
                                    "read",
                                    "failed",
                                    "unknown",
                                ].includes(String(row.state)) ||
                                ![
                                    "journal",
                                    "client_reported",
                                    "provider_observation",
                                    "provider_state",
                                    "local_attempt",
                                ].includes(String(row.provenance))
                            )
                                fail();
                            const group = canonicalJson([
                                row.participant_id,
                                row.membership_epoch,
                                row.channel,
                                row.delivery_id,
                            ]);
                            if (
                                groups.has(group) ||
                                observations.length >= 4096
                            )
                                fail();
                            groups.add(group);
                            observations.push(
                                Object.freeze({
                                    participantId:
                                        row.participant_id as ParticipantId,
                                    membershipEpoch: Number(
                                        row.membership_epoch,
                                    ),
                                    channel: String(row.channel),
                                    deliveryId: String(row.delivery_id),
                                    state: row.state as BrowserDeliveryObservation["state"],
                                    provenance:
                                        row.provenance as BrowserDeliveryObservation["provenance"],
                                    observedAt: Number(row.observed_at),
                                }),
                            );
                        }
                        authorized();
                        if (data.next === null)
                            return Object.freeze(observations);
                        if (
                            typeof data.next !== "string" ||
                            !data.next ||
                            data.next.length > 2048 ||
                            !/^[A-Za-z0-9._~-]+$/.test(data.next) ||
                            cursors.has(data.next)
                        )
                            fail();
                        after = data.next;
                        cursors.add(after);
                    } finally {
                        if (response.body && !response.body.locked)
                            this.#cleanup.track(response.body.cancel());
                    }
                }
                return fail();
            }, signal);
        } catch (error) {
            if (error instanceof ConnectError) throw error;
            throw new ConnectError(
                "transport-uncertain",
                "Application receipt service unavailable",
            );
        } finally {
            controller.abort();
            this.#active.delete(controller);
            finished();
        }
    }
}
