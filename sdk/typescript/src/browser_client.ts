import { handoffProfiles, selectedPublicationProfile, receiptFor } from "./browser_handoff_receipts.js";
import { FROZEN_READ_KINDS } from "./browser_canonical_schema.js";
import { validateBrowserCanonical } from "./browser_canonical_validation.js";
import { canonicalTimestamp } from "./uctp_datetime.js";
import { BrowserTasks } from "./browser_tasks.js";
import {
    WebTransportControl,
    WebSocketControl,
    UnsentEnvelope,
    type BrowserControlTransport,
} from "./browser_control_transport.js";
import { OperationWatches, type OperationWatch } from "./operation_watch.js";
import { ConnectError, recoverableReadRefusal } from "./errors.js";
import { canonicalJson, canonicalWireJson, jsonObject, parseCanonicalJson, type JsonObject } from "./uctp_json.js";
import {
    signEnvelope,
    validateSigningIdentity,
    verifyEnvelope,
    type ServerTrust,
    type SigningIdentity,
} from "./uctp_signing.js";
import {
    encodeEnvelope,
    envelope,
    EnvelopeReader,
    identifier,
    type Envelope,
    type Scope,
} from "./uctp_wire.js";

// Preserve the scope and completeness checks that the public problem
// intentionally omits. Only a signed refusal of one exact read qualifies.
const busyConversationReads = new WeakSet<ConnectError>();
/** @internal Consumed once by the typed conversation reader. */
export function takeBusyRead(error: unknown): boolean {
    return error instanceof ConnectError && busyConversationReads.delete(error);
}

// A typed snapshot or journal reader shares the physical writer even when
// no media is open. Give only that one read a bounded late-reply slot.
const sharedConversationReads = new WeakMap<RequestOptions, "shared" | "invitation">();
/** @internal For typed conversation readers, never raw commands or mutations. */
export function conversationReadOptions(timeoutMs: number, signal?: AbortSignal, mode: "shared" | "invitation" = "shared"): RequestOptions {
    const options = { timeoutMs, signal };
    sharedConversationReads.set(options, mode);
    return options;
}

// Keep late retries of a release already accepted by its renderer out of an
// idle event queue. Unobserved notices, changed floors and live listeners
// still follow the normal signed event path.
const acceptedVideoReleases = new WeakMap<BrowserClient, Map<string, { content: string; until: number }>>();
function releaseContent(frame: Envelope): string {
    const { id, ts, signature, ...publication } = frame;
    return canonicalWireJson(publication);
}
/** @internal Called synchronously by the original renderer after validating the signed scope and floor. */
export function rememberAcceptedVideoRelease(client: BrowserClient, frame: Envelope): void {
    if (typeof frame.operation_id !== "string") return;
    let recent = acceptedVideoReleases.get(client);
    if (!recent) {
        recent = new Map();
        acceptedVideoReleases.set(client, recent);
    }
    const now = performance.now();
    for (const [id, item] of recent) if (item.until <= now) recent.delete(id);
    if (recent.has(frame.operation_id)) return;
    const content = releaseContent(frame);
    // Oversize or evicted records retain ordinary event queue semantics.
    if (content.length > 8192) return;
    if (recent.size === 16) recent.delete(recent.keys().next().value!);
    recent.set(frame.operation_id, { content, until: now + 5000 });
}
export interface BrowserClientOptions {
    /** Explicit physical control transport; WebTransport is the default. No mutation is retried on transport loss. */
    transport?: "webtransport" | "websocket";
    url: string;
    /** Require the negotiated, signed publication receipt profile on this physical peer. */
    publicationReceipts?: boolean;
    /** Also offer connect/receiver-overlap/2. Requires publicationReceipts. */
    receiverOverlap?: boolean;
    credential: string;
    identityId: string;
    device: { id: string; kind: string; platform: string };
    signing: SigningIdentity;
    server: ServerTrust;
    /** Explicit short-lived development WebTransport certificate pins; WSS uses platform TLS trust. */
    serverCertificateHashes?: WebTransportHash[];
    timeoutMs?: number;
    signal?: AbortSignal;
}
export interface RequestOptions {
    timeoutMs?: number;
    signal?: AbortSignal;
}
// This closes only the new RTC readiness marker at the existing original-offer
// boundary. The owning replacement still pins the signed Root, original offer,
// phase, challenge and native lease; validation here creates none of them.
function publicVideoReadyOffer(payload: JsonObject, scope: Scope, bridge=false): boolean {
    const closed = (value: unknown, fields: readonly string[]): value is JsonObject => {
        if (value===null || typeof value!=="object" || Array.isArray(value)) return false;
        const keys=Reflect.ownKeys(value),descriptors=Object.getOwnPropertyDescriptors(value);
        return keys.length===fields.length && keys.every(key=>typeof key==="string"&&fields.includes(key))
            && fields.every(key=>descriptors[key]&&Object.hasOwn(descriptors[key],"value"));
    };
    const id = (value: unknown): value is string => typeof value==="string"&&identifier(value);
    const opaque = (value: unknown): value is string => typeof value==="string"&&/^[\x21-\x7e]{1,256}$/.test(value);
    const positive = (value: unknown): value is number => typeof value==="number"&&Number.isSafeInteger(value)&&value>0;
    const uint = (value: unknown,maximum:number): value is number => typeof value==="number"&&Number.isSafeInteger(value)&&value>=0&&value<=maximum;
    const marker=payload.replacement_preparation,intent=payload.webrtc_video_receive_reservation;
    if (scope.expected_revision!==0 || payload.substrate!=="websocket+webrtc" || payload.handoff_preparation!==undefined || payload.private_consultation!==undefined ||
        !jsonObject(payload.substrate_setup) || payload.substrate_setup.kind!=="websocket+webrtc" || typeof payload.substrate_setup.sdp!=="string" ||
        !closed(marker,["profile","operation_record_id",bridge?"bridge_readiness":"public_video_readiness"]) || marker.profile!==(bridge?"connect-replacement-public-video-bridge-ready-v1":"connect-replacement-public-video-ready-v1") || !id(marker.operation_record_id) ||
        !closed(intent,["profile","phase","reservation_id","nonce","preview_stream_id","preview_role","public_stream_id"]) ||
        intent.profile!=="connect/webrtc-public-video-reservation/1" || intent.phase!=="intent" || intent.preview_role!=="receive" ||
        !id(intent.reservation_id) || !id(intent.nonce) || !id(intent.preview_stream_id) || !id(intent.public_stream_id) || intent.preview_stream_id===intent.public_stream_id)
        return false;
    const ready=bridge?marker.bridge_readiness:marker.public_video_readiness;
    if (!closed(ready,bridge?["reservation_id","nonce","binding","decoded_rtp_timestamp","decoded_frames","decoder_startup"]:["reservation_id","source_cut_id","nonce","binding","decoded_frames","painted_frames","decoded_keyframes","decoder_startup"]) ||
        ready.reservation_id!==intent.reservation_id || !id(ready.nonce) || ready.nonce===intent.nonce || !positive(ready.decoded_frames)) return false;
    if(bridge) {
        const opt=payload.webrtc_public_video_bridge_opt_in;
        if(!closed(opt,["profile","carrier","presentation","feed"])||opt.profile!=="connect/webrtc-public-video-precut-bridge/1"||opt.carrier!=="webrtc-rtp"||opt.presentation!=="exclusive-public"||opt.feed!=="public-programme-private-decode"||!uint(ready.decoded_rtp_timestamp,0xffffffff)||ready.decoder_startup!=="fresh-b-receiver-precut-keyframe")return false;
    } else if(!opaque(ready.source_cut_id)||!positive(ready.painted_frames)||ready.painted_frames>ready.decoded_frames||(ready.decoded_keyframes!==null&&(!positive(ready.decoded_keyframes)||ready.decoded_keyframes>ready.decoded_frames))||ready.decoder_startup!=="fresh-receiver-first-decoded-frame")return false;
    const binding=ready.binding;
    if (!closed(binding,["stream_id","preview_stream_id","mid","stream_generation","physical_writer_incarnation","connection_generation","primary_ssrc","payload_type","clock_rate_hz","codec"]) ||
        binding.stream_id!==intent.public_stream_id || binding.preview_stream_id!==intent.preview_stream_id || !opaque(binding.mid) ||
        !positive(binding.stream_generation) || !positive(binding.connection_generation) || !opaque(binding.physical_writer_incarnation) ||
        !uint(binding.primary_ssrc,0xffffffff) || !uint(binding.payload_type,127) || binding.clock_rate_hz!==90000 || binding.codec!=="vp8") return false;
    const streams=payload.streams_offered;
    if (!Array.isArray(streams)||streams.length!==3||!streams.every(stream=>jsonObject(stream)&&id(stream.id)) ||
        new Set(streams.map(stream=>jsonObject(stream)?stream.id:undefined)).size!==3) return false;
    const role=(kind:string,direction:string,streamId:unknown)=>streams.filter(stream=>jsonObject(stream)&&stream.kind===kind&&stream.direction===direction&&(streamId===undefined||stream.id===streamId));
    return role("audio","sendrecv",undefined).length===1 && role("video","sendrecv",intent.preview_stream_id).length===1 && role("video","recvonly",intent.public_stream_id).length===1;
}
/** The server's signed notice ended this peer's authority. A command whose
 * write had started keeps an uncertain outcome; every other call was refused. */
export class BrowserAuthorityRetired extends ConnectError {
    constructor(readonly submitted: boolean) {
        super("authentication", "The server retired this connection's authority");
    }
}
/** A completed step-up also reports an assurance change, but names the new
 * assurance. Only a retired binding becomes anonymous. */
function retiresAuthority(frame: Envelope): boolean {
    return frame.type === "auth.bye" ||
        (frame.type === "identity.assurance-changed" && frame.payload.current === "anonymous");
}
/** No application command is submitted by open. The phase distinguishes a
 * physical opening failure from an unresolved/refused authentication exchange. */
export class BrowserClientOpenError extends ConnectError {
    readonly cause: unknown;
    constructor(
        readonly phase: "transport" | "authentication",
        cause: unknown,
    ) {
        const name = cause instanceof Error ? cause.name : "";
        const code =
            cause instanceof ConnectError
                ? cause.code
                : name === "AbortError"
                  ? "cancelled"
                  : ["SecurityError", "InvalidAccessError"].includes(name)
                    ? "authentication"
                    : cause instanceof TypeError || cause instanceof RangeError
                      ? "invalid-request"
                      : "transport";
        super(
            code,
            cause instanceof ConnectError
                ? cause.message
                : "Canonical browser connection failed during " + phase,
            cause instanceof ConnectError ? cause.problem : undefined,
        );
        this.name = "BrowserClientOpenError";
        Object.defineProperty(this, "cause", {
            value: cause,
            configurable: true,
        });
    }
}

const maximumHeldBytes = 4 * 1_048_576;
interface Pending {
    frames: Envelope[];
    bytes: number;
    finish: (frames: Envelope[]) => void;
    fail: (error: unknown) => void;
    terminal: (frame: Envelope) => boolean;
}

// Signed control and physical media share a transport lifetime. Only a
// committed A/V owner can keep that lifetime through a local read deadline.
const mediaOwners = new WeakMap<BrowserClient, Set<object>>();

export function publishBrowserMediaOwner(client: BrowserClient, owner: object, active: boolean): void {
    const owners = mediaOwners.get(client);
    if (active) {
        if (owners) owners.add(owner);
        else mediaOwners.set(client, new Set([owner]));
    } else if (owners) {
        owners.delete(owner);
        if (!owners.size) mediaOwners.delete(client);
    }
}

export function browserTransportSupport(): {
    secureContext: boolean;
    webTransport: boolean;
    webSocket: boolean;
    webCrypto: boolean;
} {
    return {
        secureContext: globalThis.isSecureContext === true,
        webTransport: typeof WebTransport === "function",
        webSocket: typeof WebSocket === "function",
        webCrypto: !!globalThis.crypto?.subtle,
    };
}

/** Canonical connect/2 client. A failed mutation retains its caller's logical ID. */
export class BrowserClient {
    private readonly transport: BrowserControlTransport;
    private readonly selectedTransport: "webtransport" | "websocket";
    private reader?: ReadableStreamDefaultReader<Uint8Array>;
    private writer?: WritableStreamDefaultWriter<Uint8Array>;
    private readonly pending = new Map<string, Pending>();
    private readonly abandonedReplies = new Map<string, { until: number; cid?: string; sid?: string; connid?: string }>();
    private readonly seen = new Map<string, number>();
    private readonly operations = new OperationWatches();
    private events: Envelope[] = [];
    private eventBytes = 0;
    private readonly listeners = new Set<(event: Envelope) => void>();
    private readonly closeListeners = new Set<(error: Error) => void>();
    private failure?: Error;
    private receiving?: Promise<void>;
    private handling: Promise<void> = Promise.resolve();
    private writes: Promise<void> = Promise.resolve();
    private queuedWrites = 0;
    private auth?: Envelope;
    private readonly tasks = new BrowserTasks();
    private retirement?: Promise<void>;
    /** Physical terminal cleanup, including failed opening and stream owners. */
    readonly disposed: Promise<void>;
    private constructor(private readonly options: BrowserClientOptions) {
        this.selectedTransport = options.transport ?? "webtransport";
        this.transport =
            this.selectedTransport === "websocket"
                ? new WebSocketControl(options.url)
                : new WebTransportControl(
                      options.url,
                      options.serverCertificateHashes,
                  );
        // A signed retirement notice can already be received, but still be in
        // verification, when the transport reports its end. Let the reader
        // finish first, so that the close keeps the signed cause.
        this.disposed = this.transport.closed
            .then(
                async () => {
                    await this.receiving;
                    this.close();
                },
                async (error: unknown) => {
                    await this.receiving;
                    this.close(
                        error instanceof ConnectError
                            ? error
                            : new ConnectError(
                                  "transport",
                                  "Canonical control transport closed",
                              ),
                    );
                },
            )
            .then(() => this.shutdown());
    }
    static async open(
        options: BrowserClientOptions,
        own?: (client: BrowserClient) => void,
    ): Promise<BrowserClient> {
        // A caller may reuse its draft for the next physical peer. Capture the
        // enrolled actor/key metadata before the first await; refreshing that
        // draft cannot change this peer's identity, signature or server trust.
        const { device, signing, server } = options;
        options = {
            ...options,
            transport: options.transport,
            url: options.url,
            credential: options.credential,
            identityId: options.identityId,
            device: {
                ...device,
                id: device.id,
                kind: device.kind,
                platform: device.platform,
            },
            signing: {
                ...signing,
                key: signing.key,
                keyId: signing.keyId,
                algorithm: signing.algorithm,
            },
            server: {
                ...server,
                key: server.key,
                keyId: server.keyId,
                algorithm: server.algorithm,
                notBefore: server.notBefore,
                expiresAt: server.expiresAt,
            },
            serverCertificateHashes: options.serverCertificateHashes,
            timeoutMs: options.timeoutMs,
            signal: options.signal,
        };
        const support = browserTransportSupport();
        if (
            !support.secureContext ||
            !(options.transport === "websocket"
                ? support.webSocket
                : support.webTransport) ||
            !support.webCrypto
        )
            throw new ConnectError(
                "unsupported-transport",
                "Secure context, WebCrypto and the selected control transport are required",
            );
        let url: URL;
        try {
            url = new URL(options.url);
        } catch {
            throw new ConnectError(
                "invalid-request",
                "Invalid canonical control URL",
            );
        }
        if (
            url.protocol !==
                (options.transport === "websocket" ? "wss:" : "https:") ||
            (options.transport !== undefined &&
                !["websocket", "webtransport"].includes(options.transport)) ||
            (options.transport === "websocket" &&
                options.serverCertificateHashes !== undefined) ||
            url.username ||
            url.password ||
            url.search ||
            url.hash ||
            url.port === "0" ||
            /\s/.test(options.url) ||
            (options.publicationReceipts !== undefined && typeof options.publicationReceipts !== "boolean") ||
            (options.receiverOverlap !== undefined && (typeof options.receiverOverlap !== "boolean" ||
                (options.receiverOverlap && options.publicationReceipts !== true))) ||
            !identifier(options.identityId) ||
            !identifier(options.device.id) ||
            !options.device.kind ||
            !options.device.platform ||
            !options.credential ||
            options.credential.length > 16384
        )
            throw new ConnectError(
                "invalid-request",
                "Use the selected HTTPS/WSS endpoint, enrolled credentials and transport-specific TLS options",
            );
        validateSigningIdentity(options.signing, "sign");
        validateSigningIdentity(options.server, "verify");
        const milliseconds = options.timeoutMs ?? 10000;
        if (
            !Number.isFinite(milliseconds) ||
            milliseconds < 1 ||
            milliseconds > 60000
        )
            throw new ConnectError(
                "invalid-request",
                "Deadline must be 1–60000 ms",
            );
        if (options.signal?.aborted)
            throw new ConnectError(
                "cancelled",
                "Browser connection cancelled before opening",
            );
        const until = performance.now() + milliseconds;
        let phase: "transport" | "authentication" = "transport";
        let client: BrowserClient | undefined;
        try {
            client = new BrowserClient(options);
            own?.(client);
            await client.bound(client.transport.ready, until, options.signal);
            const opening = client;
            const stream = await client.bound(
                client.tasks.track(
                    client.transport.stream().then((stream) => {
                        if (opening.closed) {
                            opening.tasks.track(stream.readable.cancel());
                            opening.tasks.track(stream.writable.abort());
                            opening.check();
                        }
                        return stream;
                    }),
                ),
                until,
                options.signal,
            );
            client.reader = stream.readable.getReader();
            client.writer = stream.writable.getWriter();
            phase = "authentication";
            const physical = client;
            physical.receiving = physical
                .pump()
                .catch((error: unknown) => physical.close(error));
            physical.tasks.track(physical.receiving);
            const receiptCapabilities: JsonObject = options.publicationReceipts === true
                ? { capabilities: { handoff_profiles: handoffProfiles(options.receiverOverlap === true) } }
                : {};
            const hello = await client.exchange(
                envelope("auth.hello", {
                    device: {
                        ...options.device,
                        sdk_version: "connect-typescript/2",
                    },
                    ...receiptCapabilities,
                    auth_methods: ["bearer"],
                    application_profiles: ["connect/2"],
                }),
                false,
                (f) => f.type === "auth.challenge" || f.type === "error",
                {
                    timeoutMs: Math.max(1, until - performance.now()),
                    signal: options.signal,
                },
            );
            const challenge = hello.at(-1)!;
            const capabilities = challenge.payload.server_capabilities;
            if (
                challenge.type !== "auth.challenge" ||
                !Array.isArray(challenge.payload.accepted_methods) ||
                !challenge.payload.accepted_methods.includes("bearer") ||
                !jsonObject(capabilities) ||
                !Array.isArray(capabilities.application_profiles) ||
                !capabilities.application_profiles.includes("connect/2")
            )
                throw new ConnectError(
                    "authentication",
                    "Server did not offer connect/2 bearer authentication",
                );
            if (options.publicationReceipts && !selectedPublicationProfile(capabilities, options.receiverOverlap === true))
                throw new ConnectError("authentication", "Peer did not negotiate required handoff publication receipts");
            const frames = await client.exchange(
                envelope(
                    "auth.response",
                    { method: "bearer", credential: options.credential, ...receiptCapabilities },
                    { in_reply_to: challenge.id },
                ),
                true,
                (f) => f.type === "auth.session" || f.type === "error",
                {
                    timeoutMs: Math.max(1, until - performance.now()),
                    signal: options.signal,
                },
            );
            const auth = frames.at(-1)!;
            if (
                auth.type !== "auth.session" ||
                auth.payload.application_profile !== "connect/2" ||
                (options.publicationReceipts === true
                    ? !selectedPublicationProfile(auth.payload.capabilities, options.receiverOverlap === true)
                    : jsonObject(auth.payload.capabilities) && auth.payload.capabilities.handoff_profiles !== undefined) ||
                auth.payload.identity_id !== options.identityId ||
                typeof auth.payload.session_token !== "string" ||
                typeof auth.payload.expires_at !== "string" ||
                !(canonicalTimestamp(auth.payload.expires_at) > Date.now())
            )
                throw new ConnectError(
                    "authentication",
                    "Server did not authenticate the enrolled participant",
                );
            client.auth = auth;
            return client;
        } catch (error) {
            client?.close(error);
            throw new BrowserClientOpenError(phase, error);
        }
    }
    get negotiatedPublicationReceipts(): boolean {
        return this.auth !== undefined && this.options.publicationReceipts === true;
    }
    get negotiatedReceiverOverlap(): boolean {
        return this.negotiatedPublicationReceipts && this.options.receiverOverlap === true;
    }
    /** Send one signed handoff.presented for the accepted publication of this
     * operation. Only ends the server's bounded old receive-only drain. */
    reportHandoffPresented(operationId: string, trackIds: string[]): void {
        if (!this.negotiatedReceiverOverlap) return;
        const owner = receiptFor(this, operationId);
        const valid = () => !!owner?.active() && (this.authenticationExpiresAt ?? 0) > Date.now();
        if (!owner || !valid() || this.queuedWrites >= 16) return;
        const frame = owner.present(trackIds);
        if (frame) void this.write(frame, true, valid).catch(() => {});
    }
    /** Actual physical control selected at construction; caller option edits cannot change it. */
    get controlTransport(): "webtransport" | "websocket" {
        return this.selectedTransport;
    }
    get identityId(): string {
        return this.options.identityId;
    }
    get deviceId(): string {
        return this.options.device.id;
    }
    get participantId(): string | undefined {
        return typeof this.auth?.payload.participant_id === "string"
            ? this.auth.payload.participant_id
            : undefined;
    }
    /** Expiry of the signed authentication observation; not a current server grant. */
    get authenticationExpiresAt(): number | undefined {
        return this.auth
            ? canonicalTimestamp(this.auth.payload.expires_at)
            : undefined;
    }
    get closed(): boolean {
        return this.failure !== undefined;
    }
    /** Media owns these streams; one datagram reader/writer per physical peer. */
    get datagrams(): WebTransportDatagramDuplexStream {
        this.check();
        const datagrams = this.transport.datagrams;
        if (!datagrams)
            throw new ConnectError(
                "unsupported-transport",
                "WebSocket media requires a WebRTC connection",
            );
        return datagrams;
    }
    private timeout(value = 10000): number {
        if (!Number.isFinite(value) || value < 1 || value > 60000)
            throw new ConnectError(
                "invalid-request",
                "Deadline must be 1–60000 ms",
            );
        return value;
    }
    /** Present only after the server's signed notice ended this peer. */
    retired(submitted: boolean): BrowserAuthorityRetired | undefined {
        return this.failure instanceof BrowserAuthorityRetired
            ? new BrowserAuthorityRetired(submitted)
            : undefined;
    }
    /** The transport ended without a notice and without a local close. */
    get lost(): boolean {
        return this.failure instanceof ConnectError && this.failure.code === "transport";
    }
    private check(): void {
        if (this.failure) throw this.failure;
    }
    private bound<T>(
        work: Promise<T>,
        until: number,
        signal?: AbortSignal,
        retirePhysical = true, retireIdleOnTimeout = false,
    ): Promise<T> {
        return new Promise((resolve, reject) => {
            const abort = () => {
                cleanup();
                const e = new ConnectError(
                    "cancelled",
                    "Browser request cancelled; retain its logical operation ID",
                );
                if (retirePhysical) this.close(e);
                reject(e);
            };
            const timer = setTimeout(
                () => {
                    cleanup();
                    const e = new ConnectError(
                        "timeout",
                        "Browser request deadline; retain its logical operation ID",
                    );
                    if (retirePhysical || (retireIdleOnTimeout && !mediaOwners.has(this))) this.close(e);
                    reject(e);
                },
                Math.max(0, until - performance.now()),
            );
            const cleanup = () => {
                clearTimeout(timer);
                signal?.removeEventListener("abort", abort);
            };
            signal?.addEventListener("abort", abort, { once: true });
            if (signal?.aborted) abort();
            work.then(
                (v) => {
                    cleanup();
                    resolve(v);
                },
                (e: unknown) => {
                    cleanup();
                    reject(e);
                },
            );
        });
    }
    private async pump(): Promise<void> {
        const codec = new EnvelopeReader();
        // An ending connection discards what its stream still holds. Take each
        // chunk as it arrives, so that a signed notice behind a frame still
        // being verified is not lost with it. Handling stays in wire order.
        let held = 0;
        for (;;) {
            // A lost stream rejects with the platform's own error type.
            const { value, done } = await this.reader!.read().catch(async (error: unknown) => {
                await this.handling;
                throw error instanceof ConnectError
                    ? error
                    : new ConnectError("transport", "Canonical control stream failed");
            });
            if (done) {
                await this.handling;
                // A frame cut off here said nothing.
                throw new ConnectError("transport", "Canonical control EOF");
            }
            held += value.byteLength;
            this.handling = this.handling
                .then(() => this.failure ? undefined : this.receive(codec.push(value)))
                .catch((error: unknown) => this.close(error))
                .finally(() => { held -= value.byteLength; });
            if (held > maximumHeldBytes) await this.handling;
        }
    }
    private async receive(frames: Iterable<Envelope>): Promise<void> {
            for (const frame of frames) {
                await verifyEnvelope(frame, this.options.server).catch((error: unknown) => {
                    // While opening, this refuses the peer's identity. Later it
                    // is no evidence that the server withdrew our authority:
                    // nobody is known to have said it.
                    throw this.auth
                        ? new ConnectError("transport", "Unverifiable server envelope")
                        : error;
                });
                this.check();
                if (retiresAuthority(frame)) {
                    this.close(new BrowserAuthorityRetired(false));
                    return;
                }
                if (frame.type === "connection.ready" && frame.payload.receiver_video_release !== undefined) {
                    // This receipt can release public pixels. Preserve its
                    // signed bytes before any application listener sees it,
                    // including when it waits in the bounded event queue.
                    const freeze = (value: unknown): void => {
                        if (value !== null && typeof value === "object") {
                            for (const child of Object.values(value)) freeze(child);
                            Object.freeze(value);
                        }
                    };
                    freeze(frame);
                }
                const now = Date.now();
                for (const [id, time] of this.seen)
                    if (time <= now - 60000) this.seen.delete(id);
                if (this.seen.has(frame.id) || this.seen.size >= 4096)
                    throw new ConnectError(
                        "protocol",
                        "Server replay or replay window exhausted",
                    );
                this.seen.set(frame.id, canonicalTimestamp(frame.ts));
                if (this.operations.accept(frame)) continue;
                if (frame.type === "handoff.published") {
                    // A receipt belongs to one authenticated target and has its
                    // own retry budget. Media and ordinary control do not wait
                    // for receipt signing or an outbound write.
                    const owner = this.negotiatedPublicationReceipts ? receiptFor(this, frame.operation_id) : undefined;
                    const valid = () => !!owner?.active() && (this.authenticationExpiresAt ?? 0) > Date.now();
                    if (owner && valid() && this.queuedWrites < 16) {
                        try { validateBrowserCanonical(frame); }
                        catch { continue; }
                        const response = owner.accept(frame);
                        if (response) void this.write(response, true, valid).catch(() => {});
                        const presented = response && this.queuedWrites < 16 ? owner.presentEarlier() : undefined;
                        if (presented) void this.write(presented, true, valid).catch(() => {});
                    }
                    continue;
                }
                this.expireAbandonedReplies(now);
                const abandoned = typeof frame.in_reply_to === "string"
                    ? this.abandonedReplies.get(frame.in_reply_to) : undefined;
                if (abandoned) {
                    for (const field of ["cid", "sid", "connid"] as const) {
                        if (abandoned[field] !== undefined && frame[field] !== undefined && frame[field] !== abandoned[field])
                            throw new ConnectError("protocol", "Late reply names a different media scope");
                    }
                    continue;
                }
                // The news that somebody answered an invitation names the
                // inviting request, but it is no reply to it. It can overtake
                // that command's own receipt.
                const answered =
                    frame.type === "session.accept" ||
                    frame.type === "session.reject";
                const p =
                    typeof frame.in_reply_to === "string" && !answered
                        ? this.pending.get(frame.in_reply_to)
                        : undefined;
                if (p) {
                    p.bytes += encodeEnvelope(frame).length;
                    if (p.frames.length >= 128 || p.bytes > 1048576)
                        throw new ConnectError(
                            "backpressure",
                            "Control reply bound exceeded",
                        );
                    p.frames.push(frame);
                    if (p.terminal(frame)) {
                        this.pending.delete(frame.in_reply_to as string);
                        p.finish(p.frames);
                    }
                } else if (this.listeners.size) {
                    for (const callback of this.listeners) callback(frame);
                } else {
                    if (frame.type === "connection.ready" && frame.in_reply_to === undefined &&
                        frame.payload.receiver_video_release !== undefined && typeof frame.operation_id === "string") {
                        const accepted = acceptedVideoReleases.get(this)?.get(frame.operation_id);
                        if (accepted && performance.now() < accepted.until && releaseContent(frame) === accepted.content) continue;
                    }
                    const size = encodeEnvelope(frame).length;
                    if (
                        this.events.length >= 256 ||
                        this.eventBytes + size > 1048576
                    )
                        throw new ConnectError(
                            "backpressure",
                            "Control event queue exhausted",
                        );
                    this.events.push(frame);
                    this.eventBytes += size;
                }
            }
    }
    /** Wait for the server's notice that an operation moved. Open it before the
     * first status read and close it when done; each notice means read again. */
    watchOperation(
        operationId: string,
        wants?: (state: unknown) => boolean,
    ): OperationWatch {
        this.check();
        return this.operations.watch(operationId, wants);
    }
    /** Notifications are hints for journal state; use operation.get/snapshots.
     * A scoped connection.ready receiver release separately describes the exact
     * published physical media owner. It never settles a logical operation. */
    onEvent(callback: (event: Envelope) => void): () => void {
        this.check();
        if (this.listeners.size >= 16)
            throw new ConnectError("backpressure", "Too many event observers");
        this.listeners.add(callback);
        const retained = this.events;
        this.events = [];
        this.eventBytes = 0;
        try {
            for (const frame of retained) callback(frame);
        } catch (error) {
            this.listeners.delete(callback);
            this.close(error);
            throw error;
        }
        return () => {
            this.listeners.delete(callback);
        };
    }
    /** Owned capture, codecs and media routes retire with the physical control peer. */
    onClose(callback: (error: Error) => void): () => void {
        if (this.failure) {
            callback(this.failure);
            return () => {};
        }
        if (this.closeListeners.size >= 16)
            throw new ConnectError(
                "backpressure",
                "Too many lifetime observers",
            );
        this.closeListeners.add(callback);
        return () => {
            this.closeListeners.delete(callback);
        };
    }
    /** Advanced protocol escape hatch; caller supplies a stable operation_id for mutations. */
    request(
        type: string,
        payload: JsonObject,
        scope: Scope = {},
        options: RequestOptions & {
            terminalType?: string;
            validateCanonical?: boolean;
        } = {},
    ): Promise<Envelope[]> {
        return this.begin(type, payload, scope, options).response;
    }
    /** Internal original-replacement continuation. A bounded receipt wait may
     * expire while its media remains usable. Late replies stay tied to the
     * abandoned request ID; writes and actual physical failures still retire. */
    requestReplacementContinuation(
        type: "connection.offer" | "operation.get",
        payload: JsonObject,
        scope: Scope,
        options: RequestOptions & { terminalType?: "connection.answer" },
    ): Promise<Envelope[]> {
        const marker = payload.replacement_preparation;
        if (
            ![scope.cid, scope.sid, scope.connid].every(
                (value) => typeof value === "string" && identifier(value),
            ) ||
            (type === "connection.offer"
                ? !jsonObject(marker) ||
                  ![
                      "connect-replacement-preparation-v1",
                      "connect-replacement-media-v1",
                      "connect-replacement-ready-v1",
                      "connect-replacement-public-video-ready-v1",
                      "connect-replacement-public-video-bridge-ready-v1",
                  ].includes(String(marker.profile)) ||
                  typeof marker.operation_record_id !== "string" ||
                  !identifier(marker.operation_record_id) ||
                  (marker.profile === "connect-replacement-ready-v1" &&
                      !validVideoPaint(marker)) ||
                  (marker.profile === "connect-replacement-public-video-ready-v1" &&
                      (this.controlTransport!=="websocket" || !publicVideoReadyOffer(payload,scope) ||
                       this.negotiatedPublicationReceipts !== (payload.handoff_receipt_track !== undefined))) ||
                  (payload.handoff_receipt_track !== undefined && marker.profile !== "connect-replacement-public-video-ready-v1") ||
                  (marker.profile === "connect-replacement-public-video-bridge-ready-v1" &&
                      (this.controlTransport!=="websocket" || !publicVideoReadyOffer(payload,scope,true))) ||
                  (options.terminalType !== undefined &&
                      marker.profile !== "connect-replacement-media-v1") ||
                  typeof scope.operation_id !== "string" ||
                  !identifier(scope.operation_id)
                : type !== "operation.get" ||
                  typeof payload.operation_id !== "string" ||
                  !identifier(payload.operation_id))
        )
            throw new ConnectError(
                "invalid-request",
                "Use a scoped original replacement continuation",
            );
        this.expireAbandonedReplies(Date.now());
        if (this.abandonedReplies.size + this.pending.size >= 64)
            throw new ConnectError(
                "backpressure",
                "Original replacement recovery window exhausted",
            );
        if (type === "operation.get") {
            // Freeze logical inputs once; every retry is a fresh signed read,
            // never a new root, physical attempt, or renewed caller budget.
            const until = performance.now() + this.timeout(options.timeoutMs);
            const original = parseCanonicalJson(
                new TextEncoder().encode(canonicalJson(payload)),
            ) as JsonObject;
            return this.replacementStatusRead(original, { ...scope }, { ...options }, until);
        }
        const frame = envelope(type, payload, scope);
        return this.exchange(
            frame,
            true,
            (value) =>
                value.type === "ack" ||
                value.type === "error" ||
                value.type === options.terminalType,
            options,
            false,
            true,
        );
    }
    private async replacementStatusRead(
        payload: JsonObject,
        scope: Scope,
        options: RequestOptions & { terminalType?: "connection.answer" },
        until: number,
    ): Promise<Envelope[]> {
        // Register before submitting the first read. A notice may arrive
        // while signing or before the server's refusal reaches this task.
        const moved = this.watchOperation(String(payload.operation_id));
        const expiry = this.authenticationExpiresAt;
        if (expiry !== undefined)
            until = Math.min(until, performance.now() + (expiry - Date.now()));
        try {
            for (;;) {
                this.check();
                if (options.signal?.aborted)
                    throw new ConnectError("cancelled", "Original replacement status cancelled");
                const remaining = until - performance.now();
                if (remaining < 1 || (expiry !== undefined && Date.now() >= expiry))
                    throw new ConnectError("timeout", "Original replacement status deadline");
                // This read covers every coalesced notice already received.
                moved.take();
                try {
                    const frames = await this.exchange(
                        envelope("operation.get", payload, scope),
                        true,
                        (value) => value.type === "ack" || value.type === "error" || value.type === options.terminalType,
                        { ...options, timeoutMs: remaining },
                        false,
                        true,
                        until,
                    );
                    if (performance.now() >= until)
                        throw new ConnectError("timeout", "Original replacement status deadline");
                    return frames;
                } catch (error) {
                    if (!recoverableReadRefusal(error)) throw error;
                    // Only a retained or subsequent notice can justify a
                    // fresh read. Preserve the physical owner on local expiry.
                    const wake = await moved.waitForChange(until - performance.now(), options.signal);
                    this.check();
                    if (wake === "deadline")
                        throw new ConnectError("timeout", "Original replacement status deadline");
                    if (wake !== "notice")
                        throw new ConnectError("cancelled", "Original replacement status cancelled");
                }
            }
        } finally {
            moved.close();
        }
    }
    private expireAbandonedReplies(now: number): void {
        for (const [id, reply] of this.abandonedReplies)
            if (reply.until <= now) this.abandonedReplies.delete(id);
    }
    /** Fresh request ID binds the server's native media parameter exchange. */
    begin(
        type: string,
        payload: JsonObject,
        scope: Scope = {},
        options: RequestOptions & {
            terminalType?: string;
            validateCanonical?: boolean;
        } = {},
    ): { id: string; response: Promise<Envelope[]> } {
        if (type === "handoff.received")
            throw new ConnectError("invalid-request", "Only the original receiver can confirm a publication notice");
        const frame = envelope(type, payload, scope);
        const response = this.exchange(
            frame,
            true,
            (f) =>
                f.type === "ack" ||
                f.type === "error" ||
                f.type === options.terminalType,
            options,
            options.validateCanonical === true,
            mediaOwners.has(this) && FROZEN_READ_KINDS.includes(type),
        );
        return { id: frame.id, response };
    }
    /** Signed one-way protocol response, such as confirming server media parameters. */
    async send(
        type: string,
        payload: JsonObject,
        scope: Scope,
        options: RequestOptions = {},
    ): Promise<string> {
        this.check();
        if (type === "handoff.received")
            throw new ConnectError("invalid-request", "Only the original receiver can confirm a publication notice");
        const until = performance.now() + this.timeout(options.timeoutMs);
        if (options.signal?.aborted)
            throw new ConnectError(
                "cancelled",
                "Browser response cancelled before submission",
            );
        const frame = envelope(type, payload, scope);
        await this.bound(this.write(frame, true), until, options.signal);
        return frame.id;
    }
    private write(frame: Envelope, signed: boolean, shouldSubmit?: () => boolean): Promise<void> {
        this.check();
        if (signed && frame.type === "connection.offer") {
            const marker = frame.payload.replacement_preparation;
            if (jsonObject(marker) && !validVideoPaint(marker))
                throw new ConnectError("invalid-request", "Invalid replacement video paint evidence");
        }
        if (this.queuedWrites >= 16)
            throw new ConnectError(
                "backpressure",
                "Control write queue exhausted",
            );
        this.queuedWrites++;
        const write = this.writes
            .then(async () => {
                this.check();
                if (shouldSubmit && !shouldSubmit()) return;
                const signedFrame = signed
                    ? await signEnvelope(frame, this.options.signing)
                    : frame;
                this.check();
                if (shouldSubmit && !shouldSubmit()) return;
                // An ended stream takes no byte of this frame.
                const open = this.writer!.desiredSize !== null;
                try {
                    await this.writer!.write(encodeEnvelope(signedFrame));
                } catch (error) {
                    // A received chunk may still hold the signed cause.
                    await this.handling;
                    throw this.retired(open && !(error instanceof UnsentEnvelope)) ??
                        (error instanceof ConnectError
                            ? error
                            : new ConnectError("transport", "Canonical control write failed"));
                }
            })
            .finally(() => {
                this.queuedWrites--;
            });
        this.writes = write.catch((error: unknown) => this.close(error));
        this.tasks.track(this.writes);
        return write;
    }
    private async exchange(
        frame: Envelope,
        signed: boolean,
        terminal: Pending["terminal"],
        options: RequestOptions,
        validateCanonical = false,
        retainMediaOnReplyTimeout = false,
        originalReadUntil?: number,
    ): Promise<Envelope[]> {
        this.check();
        const until = originalReadUntil ?? performance.now() + this.timeout(options.timeoutMs);
        if (options.signal?.aborted)
            throw new ConnectError(
                "cancelled",
                "Browser request cancelled before submission",
            );
        const mode = sharedConversationReads.get(options);
        const sharedRead = signed && sharedConversationReads.delete(options) &&
            (frame.type === "conversation.subscribe" || frame.type === "conversation.get") &&
            frame.cid !== undefined && frame.operation_id === undefined;
        // Reserve a late-reply slot even if media commits only after dispatch.
        // Only the invitation owner retires an idle peer at its own deadline.
        const invitation = sharedRead && mode === "invitation" &&
            frame.type === "conversation.get";
        const retainPeer = retainMediaOnReplyTimeout || sharedRead;
        if (retainPeer) {
            this.expireAbandonedReplies(Date.now());
            if (this.abandonedReplies.size + this.pending.size >= 64)
                throw new ConnectError("backpressure", "Signed reply recovery window exhausted");
        }
        if (this.pending.size >= 16)
            throw new ConnectError(
                "backpressure",
                "Too many outstanding requests",
            );
        let resolve!: Pending["finish"], reject!: Pending["fail"];
        const reply = new Promise<Envelope[]>((yes, no) => {
            resolve = yes;
            reject = no;
        });
        // Attach before asynchronous signing/writing: close can reject at any await.
        const result = this.bound(reply, until, options.signal, !retainPeer, invitation);
        let received = false;
        void result.catch(() => {});
        this.pending.set(frame.id, {
            frames: [],
            bytes: 0,
            finish: resolve,
            fail: reject,
            terminal,
        });
        try {
            // A queued read can expire before its turn on the signed writer.
            // Drop that unsubmitted read while already submitted work keeps its ID.
            const isolatedRead = sharedRead ||
                (retainMediaOnReplyTimeout && mediaOwners.has(this) && FROZEN_READ_KINDS.includes(frame.type));
            const shouldSubmit = isolatedRead
                ? () => this.pending.has(frame.id) && performance.now() < until && !options.signal?.aborted
                : undefined;
            const write = this.write(frame, signed, shouldSubmit);
            await this.bound(write, until, options.signal, !isolatedRead, invitation);
            const frames = await result;
            received = true;
            if (validateCanonical) {
                try {
                    for (const frame of frames) validateBrowserCanonical(frame);
                } catch {
                    const error = new ConnectError(
                        "protocol",
                        "Invalid frozen canonical response",
                    );
                    this.close(error);
                    throw error;
                }
            }
            const error = frames.find((f) => f.type === "error");
            if (error) {
                const p = error.payload;
                const problem =
                    typeof p.code === "number" &&
                    Number.isSafeInteger(p.code) &&
                    p.code >= 100 &&
                    p.code <= 599 &&
                    typeof p.category === "string" &&
                    p.category.length > 0 &&
                    p.category.length <= 128 &&
                    typeof p.reason === "string" &&
                    p.reason.length > 0 &&
                    p.reason.length <= 512
                        ? Object.freeze({
                              code: p.code,
                              category: p.category,
                              reason: p.reason,
                          })
                        : undefined;
                const refusal = new ConnectError(
                    "refused",
                    frame.type +
                        ": " +
                        (typeof error.payload.reason === "string"
                            ? error.payload.reason
                            : typeof error.payload.message === "string"
                              ? error.payload.message
                              : "Canonical request refused"),
                    problem,
                );
                if (
                    signed && frames.length === 1 &&
                    (frame.type === "conversation.get" || frame.type === "conversation.subscribe") &&
                    frame.cid !== undefined && error.cid === frame.cid &&
                    error.in_reply_to === frame.id &&
                    error.sid === undefined && error.connid === undefined &&
                    error.operation_id === undefined && error.expected_revision === undefined &&
                    problem?.code === 503 && problem.category === "authorization" &&
                    problem.reason === "authority_unavailable"
                ) busyConversationReads.add(refusal);
                throw refusal;
            }
            return frames;
        } catch (error) {
            reject(error);
            throw error;
        } finally {
            this.pending.delete(frame.id);
            if (retainPeer && !received && !this.closed)
                this.abandonedReplies.set(
                    frame.id,
                    {
                        until: Date.now() + 60000,
                        cid: typeof frame.cid === "string" ? frame.cid : undefined,
                        sid: typeof frame.sid === "string" ? frame.sid : undefined,
                        connid: typeof frame.connid === "string" ? frame.connid : undefined,
                    },
                );
            void result.catch(() => {});
        }
    }
    async createConversation(
        operationId: string,
        options: {
            tenantId?: string;
            participants?: string[];
            policy?: "persistent" | "ephemeral";
        } = {},
        request: RequestOptions = {},
    ): Promise<{ id: string; receipt: JsonObject }> {
        if (
            !identifier(operationId) ||
            !identifier(options.tenantId ?? "tnt_default") ||
            (options.participants ?? []).some((id) => !identifier(id))
        )
            throw new ConnectError(
                "invalid-request",
                "Use stable operation and enrolled identity IDs",
            );
        const frames = await this.request(
            "conversation.create",
            {
                tenant_id: options.tenantId ?? "tnt_default",
                policy: options.policy ?? "persistent",
                idle_close_secs: null,
                metadata: null,
                initial_participants: (options.participants ?? []).map(
                    (identity_id) => ({ identity_id, role: "participant" }),
                ),
            },
            { operation_id: operationId },
            request,
        );
        const ack = frames.at(-1)!;
        const details = ack.payload.details;
        const conversation = jsonObject(details)
            ? details.conversation
            : undefined;
        const receipt = jsonObject(conversation)
            ? conversation.receipt
            : undefined;
        if (
            !jsonObject(details) ||
            details.reply_complete !== true ||
            !jsonObject(conversation) ||
            !identifier(conversation.id) ||
            !jsonObject(receipt) ||
            receipt.operation_id !== operationId ||
            receipt.conversation_id !== conversation.id ||
            receipt.state !== "completed"
        )
            throw new ConnectError(
                "protocol",
                "Missing durable conversation receipt",
            );
        return { id: conversation.id, receipt };
    }
    async operationStatus(
        conversationId: string,
        operationId: string,
        options: RequestOptions = {},
    ): Promise<JsonObject> {
        const frames = await this.request(
            "operation.get",
            { operation_id: operationId },
            { cid: conversationId },
            options,
        );
        const state = frames.find(
            (f) =>
                f.type === "operation.updated" &&
                f.payload.operation_id === operationId,
        )?.payload;
        if (!state)
            throw new ConnectError("protocol", "Missing operation status");
        return state;
    }
    async keepAlive(options: RequestOptions = {}): Promise<void> {
        await this.request(
            "auth.keepalive",
            { session_token: this.auth!.payload.session_token },
            {},
            options,
        );
    }
    close(
        reason: unknown = new ConnectError("closed", "Browser client closed"),
    ): void {
        if (this.failure) return;
        this.failure =
            reason instanceof Error
                ? reason
                : new ConnectError("transport", "Browser client failed");
        this.operations.close();
        for (const p of this.pending.values()) p.fail(this.retired(true) ?? this.failure);
        this.pending.clear();
        this.abandonedReplies.clear();
        mediaOwners.delete(this);
        acceptedVideoReleases.delete(this);
        this.events = [];
        this.eventBytes = 0;
        this.listeners.clear();
        if (this.reader) this.tasks.track(this.reader.cancel());
        if (this.writer) this.tasks.track(this.writer.abort());
        this.transport.close();
        for (const callback of this.closeListeners) {
            try {
                callback(this.failure);
            } catch {
                /* Continue retiring every owner. */
            }
        }
        this.closeListeners.clear();
    }
    /** Internal unbounded join; the SDK caller supplies the outer wait budget. */
    shutdown(): Promise<void> {
        this.close();
        return (this.retirement ??= (async () => {
            await this.transport.closed.catch(() => {});
            await this.tasks.join();
            this.reader?.releaseLock();
            this.writer?.releaseLock();
        })());
    }
}

// Enforce the count relation on the frozen offer before signing. Audio-only
// readiness and the distinct pre-cut bridge decoder observation need no paint.
function validVideoPaint(marker: JsonObject): boolean {
    let video;
    if (marker.profile === "connect-replacement-ready-v1") {
        if (!jsonObject(marker.readiness)) return false;
        video = marker.readiness.video;
        if (video === undefined || video === null) return true;
    } else if (marker.profile === "connect-replacement-public-video-ready-v1") {
        video = marker.public_video_readiness;
    } else return true;
    if (!jsonObject(video)) return false;
    const { painted_frames: painted, decoded_frames: decoded } = video;
    return typeof painted === "number" && Number.isSafeInteger(painted) && painted > 0 &&
        typeof decoded === "number" && Number.isSafeInteger(decoded) && painted <= decoded;
}
