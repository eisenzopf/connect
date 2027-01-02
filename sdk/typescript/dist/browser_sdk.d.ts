import { type ConversationCloseOptions, type MessageHistoryQuery, type CanonicalHistoryPage, type SdkReceiptAcknowledgement } from "./sdk_conversation_commands.js";
import { type BrowserRawCanonical } from "./browser_sdk_raw.js";
import { type SdkCodecReconciliationOutcome } from "./sdk_codec_reconciliation.js";
import type { WebRtcAudioHandoffSelection, WebRtcVideoHandoffSelection } from "./browser_webrtc_public_video_lifecycle.js";
export type { WebRtcAudioHandoffSelection, WebRtcVideoHandoffSelection } from "./browser_webrtc_public_video_lifecycle.js";
import { type BrowserRenderRetirement } from "./browser_render_retirement.js";
export type { BrowserRenderRetirement } from "./browser_render_retirement.js";
export type { BrowserRawCanonical, BrowserValidatedEnvelope, } from "./browser_sdk_raw.js";
import { type BrowserHandoffInput, type BrowserHandoffResult, type BrowserMoveInput, type BrowserMoveResult } from "./browser_sdk_movements.js";
import type { BrowserOperationRecordId } from "./browser_sdk_consultations.js";
export type { EndpointId, DeviceId, BrowserHandoffRole, BrowserHandoffInput, BrowserHandoffResult, BrowserHandoffRoleChange, BrowserMoveTarget, BrowserMoveInput, BrowserMoveResult, BrowserMoveBindingObservation, } from "./browser_sdk_movements.js";
import { type TransitionReference, type BrowserTransitionContinuation, type BrowserConsultInput, type BrowserConsultationResult, type BrowserConsultationReturnReceipt } from "./browser_sdk_consultations.js";
export type { BrowserOperationRecordId, BrowserConsultInput, BrowserConsultationResult, BrowserConsultationReturnReceipt, BrowserTopologyChange, } from "./browser_sdk_consultations.js";
import { type BrowserDecisionReceipt } from "./browser_sdk_decisions.js";
export type { BrowserDecisionReceipt } from "./browser_sdk_decisions.js";
import { type BrowserTransportDiscovery, type BrowserApplicationReadResolver, type BrowserDeliveryObservation } from "./browser_application_reads.js";
export type { BrowserApplicationReadOptions, BrowserApplicationReadContext, BrowserApplicationReadResolver, BrowserDeliveryObservation, } from "./browser_application_reads.js";
import { type BrowserIdentityKind } from "./browser_sdk_membership.js";
export type { BrowserIdentityKind } from "./browser_sdk_membership.js";
import { type BrowserMessageAcceptance } from "./browser_sdk_messages.js";
import { type BrowserCursor } from "./browser_sdk_events.js";
export type { BrowserMessageAcceptance } from "./browser_sdk_messages.js";
export type { BrowserCursor, BrowserJournalEvent, BrowserEventStream, } from "./browser_sdk_events.js";
export declare function browserCursor(value: string): BrowserCursor;
import { type BrowserSessionMedium, type BrowserSessionUpdate } from "./browser_sdk_sessions.js";
export type { BrowserSessionMedium, BrowserSessionUpdate, } from "./browser_sdk_sessions.js";
import { type BrowserNonEmpty, type BrowserMedium, type BrowserStreamSelector, type BrowserConnectionUpdate, type BrowserConnectionUpdateReceipt, type BrowserStreamSelectionReceipt } from "./browser_sdk_streams.js";
export type { BrowserNonEmpty, BrowserStreamSelector, BrowserConnectionUpdate, BrowserConnectionUpdateReceipt, BrowserStreamSelectionReceipt, BrowserCodecObservation, BrowserStreamGateObservation, BrowserMedium, BrowserDirection, } from "./browser_sdk_streams.js";
import { type BrowserRtcConfiguration } from "./browser_sdk_webrtc.js";
import { BrowserTransportClient, type BrowserTransportState, type BrowserTransportClientOptions, type BrowserOperationReference } from "./browser_transport_client.js";
import { type ApplicationCarrier, type ApplicationReadOptions } from "./application_functions.js";
import { CanonicalError, type CanonicalErrorKind, type Certainty } from "./canonical_error.js";
import { type BrowserMediaCaptureOptions } from "./browser_media_capture.js";
import { type Json, type JsonObject } from "./uctp_json.js";
import { type Scope } from "./uctp_wire.js";
import type { SdkId, SdkRevision, ConversationId, IdentityId, ParticipantId, OperationId, SessionId, ConnectionId, StreamId, MessageId } from "./sdk_identity.js";
export type { SdkId, SdkRevision, ConversationId, IdentityId, ParticipantId, OperationId, SessionId, ConnectionId, StreamId, MessageId, } from "./sdk_identity.js";
export declare class BrowserSdkError extends CanonicalError {
    /** The recorded end of this operation, with the server's reason. */
    readonly observation?: BrowserOperationSnapshot;
    constructor(kind: CanonicalErrorKind, certainty: Certainty, operation?: BrowserOperationReference, problem?: CanonicalError["problem"], observation?: BrowserOperationSnapshot);
}
export declare function sdkId<K extends string>(value: string): SdkId<K>;
export declare function sdkRevision<K extends string>(value: number): SdkRevision<K>;
export interface BrowserSdkRequestOptions {
    readonly timeoutMs: number;
    readonly signal?: AbortSignal;
}
export interface BrowserSdkMutationOptions extends BrowserSdkRequestOptions {
    readonly operationId: OperationId;
}
export interface BrowserSdkClientOptions extends BrowserTransportClientOptions {
    readonly tenantId: string;
    readonly media?: BrowserRtcConfiguration;
    /** Explicit native WebTransport Video feedback/epoch profile; default false. */
    readonly nativeVideoFeedback?: boolean;
    readonly resolveApplicationRead?: BrowserApplicationReadResolver;
}
export type BrowserOperationState = "accepted" | "preparing" | "ready" | "committing" | "completed" | "cancelled" | "failed" | "interrupted" | "unknown";
export interface BrowserOperationSnapshot {
    readonly key: BrowserOperationReference;
    readonly state: BrowserOperationState;
    readonly revision: number;
    readonly recordId?: string;
    /** Original replacement reservation recorded; not allocation or media readiness. */
    readonly replacementPrepared?: boolean;
    readonly problem?: Json;
    /** Present only for a telephone call that the server lost in a restart. */
    readonly custody?: "held" | "released";
}
export interface BrowserCompletion<T> {
    readonly snapshot: BrowserOperationSnapshot;
    readonly value: T;
}
declare const result: unique symbol;
export interface BrowserSdkOperationReference<T> extends TransitionReference {
    readonly operationId: OperationId;
    readonly scope: {
        readonly conversationId?: ConversationId;
        readonly sessionId?: SessionId;
        readonly connectionId?: ConnectionId;
    };
    readonly [result]: (value: T) => T;
}
export type BrowserConsultationOperation = BrowserOperation<BrowserConsultationResult>;
export interface BrowserOperationKind<T> {
    readonly command: string;
    readonly [result]: (value: T) => T;
}
export interface BrowserParticipantSnapshot {
    readonly id: ParticipantId;
    readonly conversationId: ConversationId;
    readonly identityId: IdentityId;
    readonly kind: BrowserIdentityKind;
    readonly role: string;
    readonly membershipEpoch: number;
    readonly active: boolean;
    readonly removalReason: string | null;
}
export interface BrowserConversationSnapshot {
    readonly id: ConversationId;
    readonly revision: SdkRevision<"conversation">;
    readonly cursor: string;
    readonly closed: boolean;
    readonly participants: readonly BrowserParticipantSnapshot[];
}
export interface BrowserSessionSnapshot {
    readonly id: SessionId;
    readonly conversationId: ConversationId;
    readonly state: string;
    readonly media: readonly BrowserMedium[];
    readonly intent: string | null;
    readonly capabilitiesOffer: Json;
    readonly codecPreferences: readonly string[];
    readonly isMain: boolean;
    readonly revision: SdkRevision<"session">;
    readonly topologyRevision: SdkRevision<"topology">;
    readonly createdAt: number;
    readonly updatedAt: number;
    readonly endedReason: string | null;
}
export interface BrowserSessionDecision {
    readonly session: BrowserSession;
    readonly state: "rejected" | "cancelled";
    readonly topologyRevision: SdkRevision<"topology">;
    readonly reasonCode: number;
    readonly reason: string;
}
export declare const browserOperationKinds: Readonly<{
    session_handoff: BrowserOperationKind<BrowserHandoffResult>;
    connection_replace: BrowserOperationKind<BrowserMoveResult>;
    session_consult: BrowserOperationKind<BrowserConsultationResult>;
    session_consult_return: BrowserOperationKind<BrowserSession>;
    operation_cancel: BrowserOperationKind<BrowserDecisionReceipt>;
    operation_reconcile: BrowserOperationKind<BrowserDecisionReceipt>;
    connection_update: BrowserOperationKind<BrowserConnectionUpdateReceipt>;
    stream_subscribe: BrowserOperationKind<BrowserStreamSelectionReceipt>;
    stream_unsubscribe: BrowserOperationKind<BrowserStreamSelectionReceipt>;
    connection_offer: BrowserOperationKind<BrowserConnection>;
    connection_end: BrowserOperationKind<BrowserConnection>;
    conversation_create: BrowserOperationKind<BrowserConversation>;
    conversation_participant_add: BrowserOperationKind<BrowserParticipant>;
    conversation_participant_update: BrowserOperationKind<BrowserParticipant>;
    conversation_participant_remove: BrowserOperationKind<BrowserParticipant>;
    conversation_close: BrowserOperationKind<BrowserConversation>;
    message_read: BrowserOperationKind<SdkReceiptAcknowledgement>;
    message_send: BrowserOperationKind<BrowserMessageAcceptance>;
    session_invite: BrowserOperationKind<BrowserSession>;
    session_accept: BrowserOperationKind<BrowserSession>;
    session_update: BrowserOperationKind<BrowserSession>;
    session_codec_reconcile: BrowserOperationKind<SdkCodecReconciliationOutcome>;
    session_end: BrowserOperationKind<BrowserSession>;
    session_reject: BrowserOperationKind<BrowserSessionDecision>;
    session_cancel: BrowserOperationKind<BrowserSessionDecision>;
}>;
export declare class BrowserOperation<T> {
    #private;
    private readonly client;
    private readonly kind;
    readonly reference: BrowserSdkOperationReference<T>;
    /** @internal Instances are supplied by SDK-owned mutation kinds. */
    constructor(client: BrowserSdkClient, ref: TransitionReference, kind: BrowserOperationKind<T>);
    referenceJson(): Json;
    private observation;
    status(options: BrowserSdkRequestOptions): Promise<BrowserOperationSnapshot>;
    wait(options: BrowserSdkRequestOptions): Promise<BrowserCompletion<T>>;
    waitUntilReady(options: BrowserSdkRequestOptions): Promise<BrowserOperationSnapshot>;
    returnToRetained(this: BrowserOperation<BrowserConsultationResult>, input: {
        readonly expectedTopologyRevision: SdkRevision<"topology">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserSession>>;
    cancel(options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserDecisionReceipt>>;
    reconcile(input: {
        readonly outcome: "completed" | "cancelled" | "failed";
        readonly evidenceId: string;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserDecisionReceipt>>;
    /** End what the server still holds for a telephone call that it lost in a
     * restart. The recorded outcome stays and nothing is sent to the phone. */
    releaseLostCall(input: {
        /** The revision of the call that this decision was made for. */
        readonly expectedRevision: number;
        /** What the caller knows about the call, 1 to 512 bytes. */
        readonly attestation: string;
        /** The call was dialled without a ring limit. */
        readonly withoutRingLimit?: boolean;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserDecisionReceipt>>;
    private decide;
}
/** Local exposed interfaces only; permission and negotiated media are separate. */
export declare const browserSdkFeatures: Readonly<{
    originalIdOperations: "original-id-operations";
    durableEvents: "durable-events";
    incomingInvitations: "incoming-invitations";
    messageReceipts: "message-receipts";
    applicationFunctions: "application-functions";
    rawCanonical: "raw-canonical";
}>;
export interface BrowserSdkCapabilitySnapshot {
    readonly profile: "connect/2";
    readonly runtimeRole: "browser";
    readonly selectedTransport: BrowserTransportState["selectedTransport"] & string;
    readonly fallbackReason?: BrowserTransportState["fallbackReason"];
    readonly features: ReadonlySet<string>;
}
export interface BrowserSdkCapabilities {
    refresh(options: BrowserSdkRequestOptions): Promise<BrowserSdkCapabilitySnapshot>;
    require(feature: string, options: BrowserSdkRequestOptions): Promise<void>;
}
declare const submit: unique symbol;
declare const applicationOf: unique symbol;
export declare class BrowserSdkClient {
    #private;
    readonly role: "browser";
    readonly operationKinds: Readonly<{
        session_handoff: BrowserOperationKind<BrowserHandoffResult>;
        connection_replace: BrowserOperationKind<BrowserMoveResult>;
        session_consult: BrowserOperationKind<BrowserConsultationResult>;
        session_consult_return: BrowserOperationKind<BrowserSession>;
        operation_cancel: BrowserOperationKind<BrowserDecisionReceipt>;
        operation_reconcile: BrowserOperationKind<BrowserDecisionReceipt>;
        connection_update: BrowserOperationKind<BrowserConnectionUpdateReceipt>;
        stream_subscribe: BrowserOperationKind<BrowserStreamSelectionReceipt>;
        stream_unsubscribe: BrowserOperationKind<BrowserStreamSelectionReceipt>;
        connection_offer: BrowserOperationKind<BrowserConnection>;
        connection_end: BrowserOperationKind<BrowserConnection>;
        conversation_create: BrowserOperationKind<BrowserConversation>;
        conversation_participant_add: BrowserOperationKind<BrowserParticipant>;
        conversation_participant_update: BrowserOperationKind<BrowserParticipant>;
        conversation_participant_remove: BrowserOperationKind<BrowserParticipant>;
        conversation_close: BrowserOperationKind<BrowserConversation>;
        message_read: BrowserOperationKind<SdkReceiptAcknowledgement>;
        message_send: BrowserOperationKind<BrowserMessageAcceptance>;
        session_invite: BrowserOperationKind<BrowserSession>;
        session_accept: BrowserOperationKind<BrowserSession>;
        session_update: BrowserOperationKind<BrowserSession>;
        session_codec_reconcile: BrowserOperationKind<SdkCodecReconciliationOutcome>;
        session_end: BrowserOperationKind<BrowserSession>;
        session_reject: BrowserOperationKind<BrowserSessionDecision>;
        session_cancel: BrowserOperationKind<BrowserSessionDecision>;
    }>;
    readonly raw: BrowserRawCanonical;
    readonly availability: Readonly<{
        set: (input: {
            readonly state: "available" | "unavailable";
            readonly preferredRoute?: string;
            readonly expiresAt: number;
        }, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Availability>;
        get: (identityId: string, options: ApplicationReadOptions) => Promise<import("./types.js").Availability>;
    }>;
    readonly contacts: Readonly<{
        startPairing: (peerIdentityId: string, expiresAt: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./contacts.js").ContactPairing>;
        completePairing: (pairingId: string, challenge: string, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./contacts.js").ContactPairing>;
        revokePairing: (pairingId: string, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./contacts.js").ContactPairing>;
        state: (peerIdentityId: string, options: ApplicationReadOptions) => Promise<import("./contacts.js").ContactState>;
    }>;
    readonly inbox: Readonly<{
        read: (input: {
            readonly cursor?: string;
            readonly limit: number;
            readonly waitMs: number;
        }, options: ApplicationReadOptions) => Promise<import("./types.js").Inbox>;
    }>;
    readonly tasks: Readonly<{
        command: (command: import("./tasks.js").TaskCommand, options: ApplicationReadOptions) => Promise<import("./tasks.js").TaskOutcome>;
    }>;
    readonly resolve: (address: string, options: ApplicationReadOptions) => Promise<import("./types.js").Identity>;
    readonly capabilitiesOf: (address: string, conversationId: string | undefined, options: ApplicationReadOptions) => Promise<import("./types.js").Capabilities>;
    readonly browserBinding: (input: {
        readonly conversationId?: string;
        readonly sessionId?: string;
    }, options: ApplicationReadOptions) => Promise<import("./types.js").BrowserBinding>;
    readonly health: (options: ApplicationReadOptions) => Promise<import("./types.js").Health>;
    readonly membershipInvitations: (input: {
        readonly after?: string;
        readonly limit: number;
    }, options: ApplicationReadOptions) => Promise<import("./membership.js").MembershipInvitations>;
    /** The transports this deployment offers, from `GET /v2/discovery`
     * under the page's application sign-in. One request. */
    discoverTransports(options: ApplicationReadOptions): Promise<BrowserTransportDiscovery>;
    /** Internal to owned handles. */
    [applicationOf](): ApplicationCarrier;
    readonly capabilities: BrowserSdkCapabilities;
    readonly conversations: {
        list: (query: {
            readonly filter: Record<string, unknown>;
            readonly cursor?: string;
            readonly limit?: number;
        }, options: BrowserSdkRequestOptions) => Promise<import("./application_functions.js").ConversationListPage>;
        byId: (id: ConversationId) => BrowserConversation;
        create: (input: {
            policy: "persistent" | "ephemeral";
            participants: readonly IdentityId[];
            idleCloseSeconds?: number;
            metadata?: Json;
        }, options: BrowserSdkMutationOptions) => Promise<BrowserOperation<BrowserConversation>>;
    };
    readonly operations: {
        restore: <T>(saved: Json, k: BrowserOperationKind<T>) => BrowserOperation<T>;
        recover: <T>(ref: BrowserSdkOperationReference<T>) => BrowserOperation<T>;
    };
    private constructor();
    static connect(options: BrowserSdkClientOptions): Promise<BrowserSdkClient>;
    get transport(): BrowserTransportState;
    /** Renew reachability on this physical peer using its current signed session.
     * Does not refresh credentials, extend authentication expiry, reconnect,
     * or retry. Applications own the cadence and stop it before closing. */
    keepAlive(options: BrowserSdkRequestOptions): Promise<void>;
    reconnect(options?: Parameters<BrowserTransportClient["reconnect"]>[0]): Promise<void>;
    close(options: BrowserSdkRequestOptions): Promise<void>;
    [submit]<T>(k: BrowserOperationKind<T>, body: JsonObject, scope: Scope, options: BrowserSdkMutationOptions, recordScope?: Scope, continuation?: BrowserTransitionContinuation): Promise<BrowserOperation<T>>;
    incomingInvitations(options: BrowserSdkRequestOptions): BrowserIncomingInvitations;
}
export declare class BrowserParticipant {
    private readonly client;
    readonly conversationId: ConversationId;
    readonly id: ParticipantId;
    readonly receiptSnapshot?: BrowserParticipantSnapshot | undefined;
    readonly receiptConversationRevision?: SdkRevision<"conversation"> | undefined;
    /** Which endpoint the server would choose for this participant now. */
    readonly route: (input: {
        readonly purpose: import("./application_functions.js").RoutePurpose;
        readonly direction: import("./application_functions.js").RouteDirection;
        readonly media: readonly import("./application_functions.js").RouteMedium[];
        readonly transports: readonly import("./application_functions.js").EndpointTransport[];
        readonly preferredDeviceId?: string;
        readonly failover: "none" | "other_available_device";
        readonly reachability?: "require_fresh" | "allow_unknown";
    }, options: ApplicationReadOptions) => Promise<import("./application_functions.js").ParticipantRoute>;
    constructor(client: BrowserSdkClient, conversationId: ConversationId, id: ParticipantId, receiptSnapshot?: BrowserParticipantSnapshot | undefined, receiptConversationRevision?: SdkRevision<"conversation"> | undefined);
    update(input: {
        readonly role: string;
        readonly expectedConversationRevision: SdkRevision<"conversation">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserParticipant>>;
    remove(input: {
        readonly expectedConversationRevision: SdkRevision<"conversation">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserParticipant>>;
    refresh(options: BrowserSdkRequestOptions): Promise<BrowserParticipantSnapshot>;
}
export declare class BrowserConversation {
    private readonly client;
    readonly id: ConversationId;
    readonly participants: {
        add: (input: {
            readonly identityId: IdentityId;
            readonly kind: BrowserIdentityKind;
            readonly role: string;
            readonly expectedRevision: SdkRevision<"conversation">;
        }, options: BrowserSdkMutationOptions) => Promise<BrowserOperation<BrowserParticipant>>;
        byId: (id: ParticipantId) => BrowserParticipant;
        byIdentity: (id: IdentityId, options: BrowserSdkRequestOptions) => Promise<BrowserParticipant>;
    };
    readonly sessions: {
        byId: (id: SessionId) => BrowserSession;
        invite: (input: {
            sessionId: SessionId;
            to: readonly ParticipantId[];
            medium: BrowserSessionMedium;
            intent: string;
            capabilities: Json;
        }, options: BrowserSdkMutationOptions) => Promise<BrowserOperation<BrowserSession>>;
    };
    readonly files: Readonly<{
        begin: (input: {
            readonly name: string;
            readonly mediaType: string;
            readonly size: number;
            readonly sha256: string;
            readonly to: import("./types.js").MessageAudience;
            readonly expiresAt?: number;
        }, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        append: (fileId: string, offset: number, data: Uint8Array, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        finish: (fileId: string, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        delete: (fileId: string, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        read: (fileId: string, offset: number, limit: number, options: ApplicationReadOptions) => Promise<import("./types.js").ArtifactChunk>;
        inspect: (fileId: string, options: ApplicationReadOptions) => Promise<import("./types.js").Artifact>;
        issueUploadLink: (fileId: string, expiresIn: number, options: ApplicationReadOptions) => Promise<import("./types.js").ArtifactLink>;
        issueDownloadLink: (fileId: string, messageId: string, expiresIn: number, options: ApplicationReadOptions) => Promise<import("./types.js").ArtifactLink>;
        readByLink: (fileId: string, link: string, offset: number, limit: number, options: ApplicationReadOptions) => Promise<import("./types.js").ArtifactChunk>;
        appendByLink: (fileId: string, link: string, offset: number, data: Uint8Array, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        download: (fileId: string, offset: number, limit: number, options: ApplicationReadOptions) => Promise<import("./application_functions.js").ApplicationBytes>;
        upload: (fileId: string, offset: number, data: Uint8Array, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
        downloadByLink: (value: import("./types.js").ArtifactLink, offset: number, limit: number, options: ApplicationReadOptions) => Promise<import("./application_functions.js").ApplicationBytes>;
        uploadByLink: (value: import("./types.js").ArtifactLink, offset: number, data: Uint8Array, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Artifact>;
    }>;
    readonly context: Readonly<{
        deliveries: (input: {
            readonly before?: string;
            readonly limit: number;
        }, options: ApplicationReadOptions) => Promise<import("./types.js").ContextDeliveryPage>;
        view: (limit: number, options: ApplicationReadOptions) => Promise<import("./types.js").ContextView>;
    }>;
    readonly calls: Readonly<{
        status: (callId: string, options: ApplicationReadOptions) => Promise<import("./types.js").Call>;
        release: (callId: string, statement: import("./types.js").CopiedCallRelease, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").Call>;
    }>;
    readonly phoneLegs: Readonly<{
        status: (sipLegId: string, options: ApplicationReadOptions) => Promise<import("./types.js").SipLeg>;
        release: (sipLegId: string, statement: import("./types.js").CopiedCallRelease, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").SipLeg>;
    }>;
    readonly providerStatus: (options: ApplicationReadOptions) => Promise<import("./types.js").ProviderStatus>;
    readonly membership: Readonly<{
        invite: (input: {
            readonly identityId: string;
            readonly kind: "ai" | "external" | "human" | "system";
            readonly role: string;
            readonly expiresAt: number;
        }, expectedRevision: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        join: (invitationId: string, expectedRevision: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        decline: (invitationId: string, expectedRevision: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        cancelInvitation: (invitationId: string, expectedRevision: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        leave: (expectedRevision: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        shareHistory: (input: {
            readonly resources: {
                kind: "message" | "artifact" | "session" | "call" | "sip_leg" | "context_delivery" | "record" | "transcript" | "observation";
                id: string;
            }[];
            readonly participants: readonly string[];
            readonly provenance: string;
        }, expectedRevision: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        revokeHistoryShare: (sharingId: string, expectedRevision: number, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./membership.js").MembershipOutcome>;
        snapshot: (options: ApplicationReadOptions) => Promise<import("./membership.js").MembershipSnapshot>;
    }>;
    readonly reportDelivered: (messageId: string, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").ReceiptAcknowledgement>;
    readonly receiptPreferences: Readonly<{
        get: (options: ApplicationReadOptions) => Promise<import("./types.js").ReceiptPreferences>;
        set: (input: {
            readonly delivery: boolean;
            readonly read: boolean;
        }, options: import("./application_functions.js").ApplicationMutationOptions) => Promise<import("./types.js").ReceiptPreferences>;
    }>;
    constructor(client: BrowserSdkClient, id: ConversationId);
    close(input: ConversationCloseOptions, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserConversation>>;
    history(query: MessageHistoryQuery, options: BrowserSdkRequestOptions): Promise<CanonicalHistoryPage>;
    reportRead(messageId: MessageId, readAt: string, options: BrowserSdkMutationOptions): Promise<BrowserOperation<SdkReceiptAcknowledgement>>;
    send(input: {
        readonly messageId: MessageId;
        readonly to: BrowserNonEmpty<ParticipantId>;
        readonly text: string;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserMessageAcceptance>>;
    receipts(messageId: MessageId, options: BrowserSdkRequestOptions): Promise<readonly BrowserDeliveryObservation[]>;
    events(input: {
        readonly after?: BrowserCursor;
    }, options: BrowserSdkRequestOptions): import("./browser_sdk_events.js").BrowserEventStream;
    refresh(options: BrowserSdkRequestOptions): Promise<BrowserConversationSnapshot>;
}
/** A record the server delivered inside its answer. */
export interface BrowserRecordingDelivery {
    readonly delivery: "inline";
    /** The record as the server sent it, for this reader's own projection. */
    readonly vcon: string;
    readonly contentHash: string;
}
export declare class BrowserSession {
    private readonly client;
    readonly conversationId: ConversationId;
    readonly id: SessionId;
    readonly receiptSnapshot?: BrowserSessionSnapshot | undefined;
    readonly receiptConsultationReturn?: BrowserConsultationReturnReceipt | undefined;
    private readonly codecWork?;
    readonly connections: {
        /** Target-owned physical preparation for an existing endpoint move.
         * Start capture and render the returned Connection while completion is
         * pending. WebRTC completion requires decoded replacement audio/video.
         * The completion promise observes the original move, never a new offer
         * root. Existing candidate-Connection moves require separate adoption. */
        prepareReplacement: (input: {
            operation: BrowserSdkOperationReference<BrowserMoveResult>;
            audio: StreamId;
            video?: {
                send: StreamId;
                receive: StreamId;
            };
        }, options: BrowserSdkRequestOptions) => Promise<{
            readonly connection: BrowserConnection;
            readonly completion: Promise<BrowserCompletion<BrowserMoveResult>>;
        }>;
        byId: (id: ConnectionId) => BrowserConnection;
        offer: (input: {
            connectionId: ConnectionId;
            streams: BrowserNonEmpty<BrowserOfferedStream>;
            purpose?: "handoff-preparation";
        }, options: BrowserSdkMutationOptions) => Promise<BrowserOperation<BrowserConnection>>;
        /** Join the private consultation that names you, with a device of your
         * own. The record of the agent's `session.consult` is a name, not a
         * permission. The device stays muted until the server switches the
         * call; the completed operation proves only that it is ready. A failed
         * answer ends the consultation, and the agent asks again. */
        answerConsultation: (input: {
            connectionId: ConnectionId;
            consultationRecordId: BrowserOperationRecordId;
            audio: BrowserOfferedStream;
        }, options: BrowserSdkMutationOptions) => Promise<BrowserOperation<BrowserConnection>>;
    };
    private beginOffer;
    /** One page of the Session's observations over application HTTP. */
    readonly observations: (query: import("./events.js").ObservationQuery, options: ApplicationReadOptions) => Promise<import("./events.js").ObservationPage>;
    constructor(client: BrowserSdkClient, conversationId: ConversationId, id: SessionId, receiptSnapshot?: BrowserSessionSnapshot | undefined, receiptConsultationReturn?: BrowserConsultationReturnReceipt | undefined, codecWork?: BrowserOperation<SdkCodecReconciliationOutcome> | undefined);
    readonly recordings: Readonly<{
        /** One signed `recording.vcon-fetch` for this Session. Answers the
         * record when the server delivers it in the answer. A delivery by
         * reference is refused as `unsupported`: the server's record address
         * admits no sign-in of a page, so nothing is fetched from it here. */
        fetch: (selector: {
            readonly uuid?: string;
            readonly url?: string;
            readonly contentHash?: string;
        }, options: BrowserSdkRequestOptions) => Promise<BrowserRecordingDelivery>;
    }>;
    codecReconciliation(): BrowserOperation<SdkCodecReconciliationOutcome> | undefined;
    refresh(options: BrowserSdkRequestOptions): Promise<BrowserSessionSnapshot>;
    handoff(input: BrowserHandoffInput, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserHandoffResult>>;
    consult(input: BrowserConsultInput, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserConsultationResult>>;
    inviteParticipants(input: {
        readonly to: BrowserNonEmpty<ParticipantId>;
        readonly medium: BrowserSessionMedium;
        readonly intent: string;
        readonly capabilities: Json;
        readonly expectedTopologyRevision: SdkRevision<"topology">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserSession>>;
    update(input: BrowserSessionUpdate, expectedTopologyRevision: SdkRevision<"topology">, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserSession>>;
    accept(input: {
        capabilities: Json;
        expectedTopologyRevision: SdkRevision<"topology">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserSession>>;
    private decide;
    reject(input: {
        reasonCode: number;
        reason: string;
        expectedTopologyRevision: SdkRevision<"topology">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserSessionDecision>>;
    cancelInvitation(input: {
        reasonCode: number;
        reason: string;
        expectedTopologyRevision: SdkRevision<"topology">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserSessionDecision>>;
    end(input: {
        reasonCode: number;
        reason: string;
        expectedTopologyRevision: SdkRevision<"topology">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserSession>>;
}
export interface BrowserIncomingInvitation {
    readonly session: BrowserSession;
    readonly from: ParticipantId;
    readonly to: ParticipantId;
    /** Stable server invitation source, distinct from the caller mutation ID. */
    readonly operationId: OperationId;
    readonly source: {
        readonly kind: "session.invite";
        readonly correlationId: OperationId;
    };
    readonly medium: BrowserSessionMedium;
    readonly intent: string;
    readonly capabilities: Json;
}
export interface BrowserIncomingInvitations extends AsyncIterableIterator<BrowserIncomingInvitation> {
    next(): Promise<IteratorResult<BrowserIncomingInvitation, undefined>>;
    close(): Promise<void>;
}
/** Local graph/canvas sources remain caller-owned. Each capture owns its derived
 * tracks and graph edges. An optional owned stream supplies only kinds not
 * selected by audioNode/videoCanvas. Device IDs and media objects stay local. */
export type BrowserCaptureInput = {
    audio?: boolean;
    stream?: MediaStream;
    state?: BrowserMediaCaptureOptions["state"];
} & ({
    videoCanvas?: undefined;
    videoElement?: undefined;
    video?: "camera" | "screen";
    videoDeviceId?: string;
} | {
    /** Borrow a fixed-size 1–640 × 1–360 canvas; supplied streams may contain only audio. */
    videoCanvas: HTMLCanvasElement;
    videoElement?: never;
    video: "camera";
    videoDeviceId?: never;
} | {
    /** Borrow a native presentation within the video profile. */
    videoElement: HTMLVideoElement;
    videoCanvas?: never;
    video: "camera";
    videoDeviceId?: never;
}) & ({
    audioNode?: undefined;
    audioDeviceId?: string;
} | {
    audio: true;
    audioNode: AudioNode;
    audioDeviceId?: never;
});
export interface BrowserCaptureHandle {
    readonly closed: boolean;
    pause(): void;
    resume(): Promise<void>;
    close(): void;
}
export interface BrowserRenderHandle {
    /** Original playback result, including semantic failure after cleanup. */
    readonly finished: Promise<void>;
    /** Exact-owner local graph/output cleanup; rejects actual cleanup failure. */
    readonly retirement: Promise<BrowserRenderRetirement>;
    readonly diagnostics: Readonly<{
        closed: boolean;
        paused: boolean;
        audio: number;
        video: number;
    }>;
    pause(): void;
    resume(): Promise<void>;
    close(): void;
}
export interface BrowserOfferedStream {
    readonly id: StreamId;
    readonly kind: "audio" | "video" | "screen" | "data";
    readonly direction: "sendonly" | "recvonly" | "sendrecv" | "inactive";
    readonly codecs: BrowserNonEmpty<string>;
}
export interface BrowserConnectionSnapshot {
    /** Last committed stream-control observation for this physical generation.
     * Does not grant local capture, rendering or media custody. */
    readonly streamRevision?: SdkRevision<"stream">;
    readonly id: ConnectionId;
    readonly conversationId: ConversationId;
    readonly sessionId: SessionId;
    readonly participantId: ParticipantId;
    readonly generation: number;
    /** Store resource revision, independent of negotiated stream revision. */
    readonly resourceRevision: SdkRevision<"connection-resource">;
    readonly state: string;
}
export interface BrowserStreamSnapshot {
    readonly id: StreamId;
    readonly conversationId: ConversationId;
    readonly sessionId: SessionId;
    readonly connectionId: ConnectionId | null;
    readonly participantId: ParticipantId;
    readonly medium: "audio" | "video" | "screen" | "data";
    readonly state: string;
    readonly resourceRevision: SdkRevision<"stream-resource">;
    /** A current snapshot is an observation, never a local capture grant. */
    readonly ownership: "observation";
}
export declare class BrowserConnection {
    private readonly client;
    readonly conversationId: ConversationId;
    readonly sessionId: SessionId;
    readonly id: ConnectionId;
    readonly receiptStreamRevision?: SdkRevision<"stream"> | undefined;
    /** Restart only this physical's original WebRTC peer. The operation ID,
     * complete offer and pending application stay with that owner on timeout.
     * Completion records server-observed ICE; decoded media remains separate. */
    restartIce(expectedStreamRevision: SdkRevision<"stream">, expectedIceGeneration: number, options: BrowserSdkMutationOptions): Promise<import("./browser_webrtc_restart.js").WebRtcIceRestartReceipt>;
    readonly streams: {
        subscribe: (input: {
            readonly selectors: BrowserNonEmpty<BrowserStreamSelector>;
            readonly expectedStreamRevision: SdkRevision<"stream">;
        }, options: BrowserSdkMutationOptions) => Promise<BrowserOperation<BrowserStreamSelectionReceipt>>;
        unsubscribe: (input: {
            readonly streams: BrowserNonEmpty<StreamId>;
            readonly expectedStreamRevision: SdkRevision<"stream">;
        }, options: BrowserSdkMutationOptions) => Promise<BrowserOperation<BrowserStreamSelectionReceipt>>;
        byId: (id: StreamId) => BrowserStream;
        list: (options: BrowserSdkRequestOptions) => Promise<readonly BrowserStream[]>;
    };
    constructor(client: BrowserSdkClient, conversationId: ConversationId, sessionId: SessionId, id: ConnectionId, receiptStreamRevision?: SdkRevision<"stream"> | undefined);
    refresh(options: BrowserSdkRequestOptions): Promise<BrowserConnectionSnapshot>;
    update(input: BrowserConnectionUpdate, expectedStreamRevision: SdkRevision<"stream">, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserConnectionUpdateReceipt>>;
    replaceDevice(input: BrowserMoveInput, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserMoveResult>>;
    end(input: {
        reasonCode: number;
        reason: string;
        expectedStreamRevision?: SdkRevision<"stream">;
    }, options: BrowserSdkMutationOptions): Promise<BrowserOperation<BrowserConnection>>;
    private native;
    /** Local capture is explicit and owns only this physical's negotiated senders. */
    capture(input: BrowserCaptureInput, options: BrowserSdkRequestOptions): Promise<BrowserCaptureHandle>;
    /** Decoded frames route to the owned renderer without protocol callbacks in app code. */
    render(input: {
        audio?: boolean;
        video?: readonly {
            stream: BrowserStream;
            canvas: HTMLCanvasElement;
        }[];
        volume?: number;
        /** Use the browser's native WebRTC audio element output. */
        audioOutput?: "element";
        /** For a prepared WebRTC bridge target. Called when its original
         * decoded audio output starts, before the SDK submits public Ready. */
        onReplacementAudio?: (selection: WebRtcAudioHandoffSelection) => void | Promise<void>;
        /** Called synchronously after the first eligible public B paint
         * following the signed cut, independently of terminal settlement. */
        onReplacementVideo?: (selection: WebRtcVideoHandoffSelection) => void;
    }, options: BrowserSdkRequestOptions): Promise<BrowserRenderHandle>;
}
export declare class BrowserStream {
    private readonly client;
    readonly conversationId: ConversationId;
    readonly sessionId: SessionId;
    readonly connectionId: ConnectionId;
    readonly id: StreamId;
    constructor(client: BrowserSdkClient, conversationId: ConversationId, sessionId: SessionId, connectionId: ConnectionId, id: StreamId);
    /** @internal Only validates handle parentage, never current authority. */
    belongs(client: BrowserSdkClient, cid: ConversationId, sid: SessionId, connid: ConnectionId): boolean;
    refresh(options: BrowserSdkRequestOptions): Promise<BrowserStreamSnapshot>;
}
