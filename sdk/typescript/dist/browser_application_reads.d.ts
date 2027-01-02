import { BrowserDeadline } from "./browser_deadline.js";
import { type Json } from "./uctp_json.js";
import type { ConversationId, MessageId, ParticipantId } from "./sdk_identity.js";
import type { ApplicationByteAddress, ApplicationBytes, ApplicationOperationBody } from "./application_functions.js";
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
export type BrowserApplicationReadResolver = (context: BrowserApplicationReadContext) => Promise<BrowserApplicationReadOptions>;
export interface BrowserDeliveryObservation {
    readonly participantId: ParticipantId;
    readonly membershipEpoch: number;
    readonly channel: string;
    readonly deliveryId: string;
    readonly state: "queued" | "accepted" | "delivered" | "read" | "failed" | "unknown";
    readonly provenance: "journal" | "client_reported" | "provider_observation" | "provider_state" | "local_attempt";
    readonly observedAt: number;
}
export declare function applicationReadOrigin(value: string): string;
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
export declare class BrowserApplicationReads {
    #private;
    readonly resolve: BrowserApplicationReadResolver | undefined;
    readonly identityId: string;
    readonly deviceId: string;
    constructor(resolve: BrowserApplicationReadResolver | undefined, identityId: string, deviceId: string);
    retire(): Promise<void>;
    /** Ask the page for this device's short-lived application sign-in and
     * check it. Shared by the receipt read and the named functions. */
    sign(signal: AbortSignal, budget: BrowserDeadline, physicalEpoch: number, check: () => void): Promise<{
        readonly profile: BrowserApplicationReadOptions;
        readonly authorized: () => void;
    }>;
    /** One `GET /v2/discovery`: the transports this deployment offers, as the
     * server states them. The answer installs no trust and grants nothing. */
    discovery(options: {
        timeoutMs: number;
        signal?: AbortSignal;
    }, physicalEpoch: number, current: () => void): Promise<BrowserTransportDiscovery>;
    /** One `POST /v1/operations`. Answers the outcome `{kind, data}`. */
    operation(body: ApplicationOperationBody, options: {
        timeoutMs: number;
        signal?: AbortSignal;
    }, physicalEpoch: number, current: () => void, sending?: () => void): Promise<Json>;
    download(address: ApplicationByteAddress & {
        readonly limit: number;
    }, options: {
        timeoutMs: number;
        signal?: AbortSignal;
    }, physicalEpoch: number, current: () => void): Promise<ApplicationBytes>;
    upload(address: ApplicationByteAddress & {
        readonly data: Uint8Array;
        readonly requestId: string;
    }, options: {
        timeoutMs: number;
        signal?: AbortSignal;
    }, physicalEpoch: number, current: () => void, sending?: () => void): Promise<Json>;
    receipts(cid: ConversationId, mid: MessageId, options: {
        timeoutMs: number;
        signal?: AbortSignal;
    }, physicalEpoch: number, current: () => void): Promise<readonly BrowserDeliveryObservation[]>;
}
