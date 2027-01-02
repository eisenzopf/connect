import { type TaskCommand, type TaskOutcome } from "./tasks.js";
import type { ArtifactLink, CopiedCallRelease, MembershipAction, MessageAudience, ObservationQuery } from "./types.js";
export interface ApplicationReadOptions {
    readonly timeoutMs: number;
    readonly signal?: AbortSignal;
}
export interface ApplicationMutationOptions extends ApplicationReadOptions {
    /** Sent as the endpoint's `request_id` (membership: `operation_id`). */
    readonly operationId: string;
    readonly extensions?: unknown;
}
export interface ApplicationBytes {
    readonly data: Uint8Array;
    readonly offset: number;
    readonly eof: boolean;
}
export type ApplicationOperationBody = {
    readonly op: string;
} & Record<string, unknown>;
export interface ApplicationByteAddress {
    readonly conversationId: string;
    readonly fileId: string;
    readonly link?: ArtifactLink;
    readonly offset: number;
}
/** How one package carries a request. It owns sign-in, deadline and errors. */
export interface ApplicationCarrier {
    /** The exact `POST /v1/operations` body; answers `{kind, data}`. */
    operation(body: ApplicationOperationBody, changing: boolean, options: ApplicationReadOptions): Promise<unknown>;
    download(address: ApplicationByteAddress & {
        readonly limit: number;
    }, options: ApplicationReadOptions): Promise<ApplicationBytes>;
    /** Answers `{kind: "artifact", data}`. */
    upload(address: ApplicationByteAddress & {
        readonly data: Uint8Array;
        readonly requestId: string;
    }, options: ApplicationReadOptions): Promise<unknown>;
    /** A request that this package will not form. Nothing was sent. */
    invalid(): never;
    /** An answer of another kind or shape than the function's. */
    protocol(): never;
}
export type RoutePurpose = "session" | "message";
export type RouteDirection = "outgoing" | "incoming";
export type RouteMedium = "audio" | "video" | "screen" | "data" | "messages" | "files";
export type EndpointTransport = "quic" | "webtransport" | "webrtc" | "sip" | "telephone" | "sms" | "vapi_voice" | "vapi_chat";
export interface ParticipantRoute {
    conversation_id: string;
    conversation_revision: number;
    participant_id: string;
    membership_epoch: number;
    reason: string;
    selected: Record<string, unknown> | null;
    candidates: Record<string, unknown>[];
}
type HistoryResources = Extract<MembershipAction, {
    action: "share_history";
}>["resources"];
type MemberKind = Extract<MembershipAction, {
    action: "invite";
}>["kind"];
/** Standard padded base64 for the JSON forms of file data. */
export declare function applicationBase64(data: Uint8Array): string;
/** Functions of the client itself. */
export declare function applicationClientFunctions(carrier: ApplicationCarrier): Readonly<{
    availability: Readonly<{
        set: (input: {
            readonly state: "available" | "unavailable";
            readonly preferredRoute?: string;
            readonly expiresAt: number;
        }, options: ApplicationMutationOptions) => Promise<import("./types.js").Availability>;
        get: (identityId: string, options: ApplicationReadOptions) => Promise<import("./types.js").Availability>;
    }>;
    contacts: Readonly<{
        startPairing: (peerIdentityId: string, expiresAt: number, options: ApplicationMutationOptions) => Promise<import("./contacts.js").ContactPairing>;
        completePairing: (pairingId: string, challenge: string, options: ApplicationMutationOptions) => Promise<import("./contacts.js").ContactPairing>;
        revokePairing: (pairingId: string, options: ApplicationMutationOptions) => Promise<import("./contacts.js").ContactPairing>;
        state: (peerIdentityId: string, options: ApplicationReadOptions) => Promise<import("./contacts.js").ContactState>;
    }>;
    inbox: Readonly<{
        /** One request. The server holds the wait; nothing loops here. */
        read: (input: {
            readonly cursor?: string;
            readonly limit: number;
            readonly waitMs: number;
        }, options: ApplicationReadOptions) => Promise<import("./types.js").Inbox>;
    }>;
    tasks: Readonly<{
        /** One connect-task/1 command. It carries its own request id. */
        command: (command: TaskCommand, options: ApplicationReadOptions) => Promise<TaskOutcome>;
    }>;
    resolve: (address: string, options: ApplicationReadOptions) => Promise<import("./types.js").Identity>;
    /** What another address can do. Not `capabilities` of this package. */
    capabilitiesOf: (address: string, conversationId: string | undefined, options: ApplicationReadOptions) => Promise<import("./types.js").Capabilities>;
    browserBinding: (input: {
        readonly conversationId?: string;
        readonly sessionId?: string;
    }, options: ApplicationReadOptions) => Promise<import("./types.js").BrowserBinding>;
    health: (options: ApplicationReadOptions) => Promise<import("./types.js").Health>;
    /** Invitations to Conversations. Not the live Session invitations. */
    membershipInvitations: (input: {
        readonly after?: string;
        readonly limit: number;
    }, options: ApplicationReadOptions) => Promise<import("./membership.js").MembershipInvitations>;
}>;
/** Functions of one Conversation. */
export declare function applicationConversationFunctions(carrier: ApplicationCarrier, conversation_id: string): Readonly<{
    files: Readonly<{
        begin: (input: {
            readonly name: string;
            readonly mediaType: string;
            readonly size: number;
            readonly sha256: string;
            readonly to: MessageAudience;
            readonly expiresAt?: number;
        }, options: ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        /** At most 32 KiB for one call; the JSON form carries base64. */
        append: (fileId: string, offset: number, data: Uint8Array, options: ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        finish: (fileId: string, options: ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        delete: (fileId: string, options: ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        read: (fileId: string, offset: number, limit: number, options: ApplicationReadOptions) => Promise<import("./types.js").ArtifactChunk>;
        inspect: (fileId: string, options: ApplicationReadOptions) => Promise<import("./types.js").Artifact>;
        issueUploadLink: (fileId: string, expiresIn: number, options: ApplicationReadOptions) => Promise<ArtifactLink>;
        issueDownloadLink: (fileId: string, messageId: string, expiresIn: number, options: ApplicationReadOptions) => Promise<ArtifactLink>;
        /** The link is a secret. It is sent and never kept or printed. */
        readByLink: (fileId: string, link: string, offset: number, limit: number, options: ApplicationReadOptions) => Promise<import("./types.js").ArtifactChunk>;
        appendByLink: (fileId: string, link: string, offset: number, data: Uint8Array, options: ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        /** Raw bytes on the byte route, at most 1 MiB for one call. */
        download: (fileId: string, offset: number, limit: number, options: ApplicationReadOptions) => Promise<ApplicationBytes>;
        upload: (fileId: string, offset: number, data: Uint8Array, options: ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        downloadByLink: (value: ArtifactLink, offset: number, limit: number, options: ApplicationReadOptions) => Promise<ApplicationBytes>;
        uploadByLink: (value: ArtifactLink, offset: number, data: Uint8Array, options: ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
    }>;
    context: Readonly<{
        deliveries: (input: {
            readonly before?: string;
            readonly limit: number;
        }, options: ApplicationReadOptions) => Promise<import("./types.js").ContextDeliveryPage>;
        view: (limit: number, options: ApplicationReadOptions) => Promise<import("./types.js").ContextView>;
    }>;
    calls: Readonly<{
        status: (callId: string, options: ApplicationReadOptions) => Promise<import("./types.js").Call>;
        release: (callId: string, statement: CopiedCallRelease, options: ApplicationMutationOptions) => Promise<import("./types.js").Call>;
    }>;
    phoneLegs: Readonly<{
        status: (sipLegId: string, options: ApplicationReadOptions) => Promise<import("./types.js").SipLeg>;
        release: (sipLegId: string, statement: CopiedCallRelease, options: ApplicationMutationOptions) => Promise<import("./types.js").SipLeg>;
    }>;
    providerStatus: (options: ApplicationReadOptions) => Promise<import("./types.js").ProviderStatus>;
    membership: Readonly<{
        invite: (input: {
            readonly identityId: string;
            readonly kind: MemberKind;
            readonly role: string;
            readonly expiresAt: number;
        }, expectedRevision: number, options: ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        join: (invitationId: string, expectedRevision: number, options: ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        decline: (invitationId: string, expectedRevision: number, options: ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        cancelInvitation: (invitationId: string, expectedRevision: number, options: ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        leave: (expectedRevision: number, options: ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        shareHistory: (input: {
            readonly resources: HistoryResources;
            readonly participants: readonly string[];
            readonly provenance: string;
        }, expectedRevision: number, options: ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        revokeHistoryShare: (sharingId: string, expectedRevision: number, options: ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        snapshot: (options: ApplicationReadOptions) => Promise<import("./membership.js").MembershipSnapshot>;
    }>;
    /** The caller's own device has the message. Reading is `markRead`. */
    reportDelivered: (messageId: string, options: ApplicationMutationOptions) => Promise<import("./types.js").ReceiptAcknowledgement>;
    receiptPreferences: Readonly<{
        get: (options: ApplicationReadOptions) => Promise<import("./types.js").ReceiptPreferences>;
        set: (input: {
            readonly delivery: boolean;
            readonly read: boolean;
        }, options: ApplicationMutationOptions) => Promise<import("./types.js").ReceiptPreferences>;
    }>;
}>;
/** `Session.observations`. */
export declare function applicationSessionObservations(carrier: ApplicationCarrier, conversation_id: string, session_id: string): (query: ObservationQuery, options: ApplicationReadOptions) => Promise<import("./events.js").ObservationPage>;
/** `Participant.route`. */
export declare function applicationParticipantRoute(carrier: ApplicationCarrier, conversation_id: string, participant_id: string): (input: {
    readonly purpose: RoutePurpose;
    readonly direction: RouteDirection;
    readonly media: readonly RouteMedium[];
    readonly transports: readonly EndpointTransport[];
    readonly preferredDeviceId?: string;
    readonly failover: "none" | "other_available_device";
    readonly reachability?: "require_fresh" | "allow_unknown";
}, options: ApplicationReadOptions) => Promise<ParticipantRoute>;
export type ApplicationClientFunctions = ReturnType<typeof applicationClientFunctions>;
export type ApplicationConversationFunctions = ReturnType<typeof applicationConversationFunctions>;
/** One page of `conversation.list`, as the acknowledgement carries it. */
export interface ConversationListPage {
    readonly conversations: readonly Record<string, unknown>[];
    readonly next_cursor: string | null;
}
/** `Client.conversations.list`: one signed `conversation.list` command for
 * one call, on the client's own connection. `read` sends one canonical read
 * and answers its replies, the acknowledgement last. */
export declare function canonicalConversationList<O>(fail: Pick<ApplicationCarrier, "invalid" | "protocol">, read: (envelope: Record<string, unknown>, options: O) => Promise<readonly {
    readonly value: unknown;
}[]>): (query: {
    readonly filter: Record<string, unknown>;
    readonly cursor?: string;
    readonly limit?: number;
}, options: O) => Promise<ConversationListPage>;
export {};
