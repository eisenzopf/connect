import { type OperationWatch } from "./operation_watch.js";
import { ConnectError } from "./errors.js";
import { type JsonObject } from "./uctp_json.js";
import { type ServerTrust, type SigningIdentity } from "./uctp_signing.js";
import { type Envelope, type Scope } from "./uctp_wire.js";
/** @internal Consumed once by the typed conversation reader. */
export declare function takeBusyRead(error: unknown): boolean;
/** @internal For typed conversation readers, never raw commands or mutations. */
export declare function conversationReadOptions(timeoutMs: number, signal?: AbortSignal, mode?: "shared" | "invitation"): RequestOptions;
/** @internal Called synchronously by the original renderer after validating the signed scope and floor. */
export declare function rememberAcceptedVideoRelease(client: BrowserClient, frame: Envelope): void;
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
    device: {
        id: string;
        kind: string;
        platform: string;
    };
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
/** The server's signed notice ended this peer's authority. A command whose
 * write had started keeps an uncertain outcome; every other call was refused. */
export declare class BrowserAuthorityRetired extends ConnectError {
    readonly submitted: boolean;
    constructor(submitted: boolean);
}
/** No application command is submitted by open. The phase distinguishes a
 * physical opening failure from an unresolved/refused authentication exchange. */
export declare class BrowserClientOpenError extends ConnectError {
    readonly phase: "transport" | "authentication";
    readonly cause: unknown;
    constructor(phase: "transport" | "authentication", cause: unknown);
}
export declare function publishBrowserMediaOwner(client: BrowserClient, owner: object, active: boolean): void;
export declare function browserTransportSupport(): {
    secureContext: boolean;
    webTransport: boolean;
    webSocket: boolean;
    webCrypto: boolean;
};
/** Canonical connect/2 client. A failed mutation retains its caller's logical ID. */
export declare class BrowserClient {
    private readonly options;
    private readonly transport;
    private readonly selectedTransport;
    private reader?;
    private writer?;
    private readonly pending;
    private readonly abandonedReplies;
    private readonly seen;
    private readonly operations;
    private events;
    private eventBytes;
    private readonly listeners;
    private readonly closeListeners;
    private failure?;
    private receiving?;
    private handling;
    private writes;
    private queuedWrites;
    private auth?;
    private readonly tasks;
    private retirement?;
    /** Physical terminal cleanup, including failed opening and stream owners. */
    readonly disposed: Promise<void>;
    private constructor();
    static open(options: BrowserClientOptions, own?: (client: BrowserClient) => void): Promise<BrowserClient>;
    get negotiatedPublicationReceipts(): boolean;
    get negotiatedReceiverOverlap(): boolean;
    /** Send one signed handoff.presented for the accepted publication of this
     * operation. Only ends the server's bounded old receive-only drain. */
    reportHandoffPresented(operationId: string, trackIds: string[]): void;
    /** Actual physical control selected at construction; caller option edits cannot change it. */
    get controlTransport(): "webtransport" | "websocket";
    get identityId(): string;
    get deviceId(): string;
    get participantId(): string | undefined;
    /** Expiry of the signed authentication observation; not a current server grant. */
    get authenticationExpiresAt(): number | undefined;
    get closed(): boolean;
    /** Media owns these streams; one datagram reader/writer per physical peer. */
    get datagrams(): WebTransportDatagramDuplexStream;
    private timeout;
    /** Present only after the server's signed notice ended this peer. */
    retired(submitted: boolean): BrowserAuthorityRetired | undefined;
    /** The transport ended without a notice and without a local close. */
    get lost(): boolean;
    private check;
    private bound;
    private pump;
    private receive;
    /** Wait for the server's notice that an operation moved. Open it before the
     * first status read and close it when done; each notice means read again. */
    watchOperation(operationId: string, wants?: (state: unknown) => boolean): OperationWatch;
    /** Notifications are hints for journal state; use operation.get/snapshots.
     * A scoped connection.ready receiver release separately describes the exact
     * published physical media owner. It never settles a logical operation. */
    onEvent(callback: (event: Envelope) => void): () => void;
    /** Owned capture, codecs and media routes retire with the physical control peer. */
    onClose(callback: (error: Error) => void): () => void;
    /** Advanced protocol escape hatch; caller supplies a stable operation_id for mutations. */
    request(type: string, payload: JsonObject, scope?: Scope, options?: RequestOptions & {
        terminalType?: string;
        validateCanonical?: boolean;
    }): Promise<Envelope[]>;
    /** Internal original-replacement continuation. A bounded receipt wait may
     * expire while its media remains usable. Late replies stay tied to the
     * abandoned request ID; writes and actual physical failures still retire. */
    requestReplacementContinuation(type: "connection.offer" | "operation.get", payload: JsonObject, scope: Scope, options: RequestOptions & {
        terminalType?: "connection.answer";
    }): Promise<Envelope[]>;
    private replacementStatusRead;
    private expireAbandonedReplies;
    /** Fresh request ID binds the server's native media parameter exchange. */
    begin(type: string, payload: JsonObject, scope?: Scope, options?: RequestOptions & {
        terminalType?: string;
        validateCanonical?: boolean;
    }): {
        id: string;
        response: Promise<Envelope[]>;
    };
    /** Signed one-way protocol response, such as confirming server media parameters. */
    send(type: string, payload: JsonObject, scope: Scope, options?: RequestOptions): Promise<string>;
    private write;
    private exchange;
    createConversation(operationId: string, options?: {
        tenantId?: string;
        participants?: string[];
        policy?: "persistent" | "ephemeral";
    }, request?: RequestOptions): Promise<{
        id: string;
        receipt: JsonObject;
    }>;
    operationStatus(conversationId: string, operationId: string, options?: RequestOptions): Promise<JsonObject>;
    keepAlive(options?: RequestOptions): Promise<void>;
    close(reason?: unknown): void;
    /** Internal unbounded join; the SDK caller supplies the outer wait budget. */
    shutdown(): Promise<void>;
}
