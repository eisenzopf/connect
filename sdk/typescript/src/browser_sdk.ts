import {
    type ConversationCloseOptions,
    type MessageHistoryQuery,
    type CanonicalHistoryPage,
    type SdkReceiptAcknowledgement,
    closeInput,
    historyInput,
    historyPage,
    reportInput,
    reportOutcome,
    closedConversation,
    verifyMutation,
    verifyReplies,
} from "./sdk_conversation_commands.js";
import {
    createBrowserRaw,
    type BrowserRawCanonical,
} from "./browser_sdk_raw.js";
import { BrowserTasks } from "./browser_tasks.js";
import { OperationNews } from "./operation_watch.js";
import { codecCommand, codecOutcome, type SdkCodecReconciliationOutcome } from "./sdk_codec_reconciliation.js";
import { WebRtcReceiveReservationIntentOwner, type OriginalWebRtcReceiveReservation } from "./browser_webrtc_receive_reservation.js";
import type { WebRtcAudioHandoffSelection, WebRtcVideoHandoffSelection } from "./browser_webrtc_public_video_lifecycle.js";
export type { WebRtcAudioHandoffSelection, WebRtcVideoHandoffSelection } from "./browser_webrtc_public_video_lifecycle.js";
import {
    preserveRenderRetirement,
    type BrowserRenderRetirement,
} from "./browser_render_retirement.js";
export type { BrowserRenderRetirement } from "./browser_render_retirement.js";
export type {
    BrowserRawCanonical,
    BrowserValidatedEnvelope,
} from "./browser_sdk_raw.js";
import {
    handoffIntent,
    moveIntent,
    movementCompletion,
    type BrowserHandoffInput,
    type BrowserHandoffResult,
    type BrowserMoveInput,
    type BrowserMoveResult,
} from "./browser_sdk_movements.js";
import type { BrowserOperationRecordId } from "./browser_sdk_consultations.js";
export type {
    EndpointId,
    DeviceId,
    BrowserHandoffRole,
    BrowserHandoffInput,
    BrowserHandoffResult,
    BrowserHandoffRoleChange,
    BrowserMoveTarget,
    BrowserMoveInput,
    BrowserMoveResult,
    BrowserMoveBindingObservation,
} from "./browser_sdk_movements.js";
import {
    transitionCommand,
    transitionContinuation,
    transitionObservation,
    consultationCompletion,
    consultBody,
    type TransitionReference,
    type BrowserTransitionContinuation,
    type BrowserConsultInput,
    type BrowserConsultationResult,
    type BrowserConsultationReturnReceipt,
    type BrowserTopologyChange,
} from "./browser_sdk_consultations.js";
export type {
    BrowserOperationRecordId,
    BrowserConsultInput,
    BrowserConsultationResult,
    BrowserConsultationReturnReceipt,
    BrowserTopologyChange,
} from "./browser_sdk_consultations.js";
import {
    operationDecisionResult,
    type BrowserDecisionReceipt,
} from "./browser_sdk_decisions.js";
export type { BrowserDecisionReceipt } from "./browser_sdk_decisions.js";
import {
    BrowserApplicationReads,
    type BrowserTransportDiscovery,
    type BrowserApplicationReadResolver,
    type BrowserDeliveryObservation,
} from "./browser_application_reads.js";
export type {
    BrowserApplicationReadOptions,
    BrowserApplicationReadContext,
    BrowserApplicationReadResolver,
    BrowserDeliveryObservation,
} from "./browser_application_reads.js";
import {
    identityKind,
    membershipRole,
    membershipRevision,
    participantView,
    membershipResult,
    type BrowserIdentityKind,
} from "./browser_sdk_membership.js";
export type { BrowserIdentityKind } from "./browser_sdk_membership.js";
import {
    messageBody,
    messageResult,
    type BrowserMessageAcceptance,
} from "./browser_sdk_messages.js";
import {
    BrowserEventLeases,
    createBrowserEvents,
    isBrowserCursor,
    type BrowserCursor,
} from "./browser_sdk_events.js";
export type { BrowserMessageAcceptance } from "./browser_sdk_messages.js";
export type {
    BrowserCursor,
    BrowserJournalEvent,
    BrowserEventStream,
} from "./browser_sdk_events.js";
export function browserCursor(value: string): BrowserCursor {
    if (!isBrowserCursor(value)) invalid();
    return value;
}
import { BrowserInvitationInbox } from "./browser_sdk_inbox.js";
import {
    fields,
    nonEmpty,
    sessionInviteBody,
    sessionUpdateBody,
    sessionCapabilities,
    offeredStreams,
    type BrowserSessionMedium,
    type BrowserSessionUpdate,
} from "./browser_sdk_sessions.js";
export type {
    BrowserSessionMedium,
    BrowserSessionUpdate,
} from "./browser_sdk_sessions.js";
import {
    subscribeBody,
    unsubscribeBody,
    updateBody,
    selectionResult,
    updateResult,
    type BrowserNonEmpty,
    type BrowserMedium,
    type BrowserStreamSelector,
    type BrowserConnectionUpdate,
    type BrowserConnectionUpdateReceipt,
    type BrowserStreamSelectionReceipt,
} from "./browser_sdk_streams.js";
export type {
    BrowserNonEmpty,
    BrowserStreamSelector,
    BrowserConnectionUpdate,
    BrowserConnectionUpdateReceipt,
    BrowserStreamSelectionReceipt,
    BrowserCodecObservation,
    BrowserStreamGateObservation,
    BrowserMedium,
    BrowserDirection,
} from "./browser_sdk_streams.js";
import {
    BrowserRtcConnection,
    type BrowserRtcConfiguration,
} from "./browser_sdk_webrtc.js";
import { browserIceConfiguration } from "./browser_ice.js";
import {
    BrowserTransportClient, invitationPageOptions,
    type BrowserTransportState,
    type BrowserTransportClientOptions,
    type BrowserOperationReference,
} from "./browser_transport_client.js";
import { BrowserAuthorityRetired, BrowserClient, takeBusyRead, type RequestOptions } from "./browser_client.js";
import {
    applicationClientFunctions,
    canonicalConversationList,
    applicationConversationFunctions,
    applicationParticipantRoute,
    applicationSessionObservations,
    type ApplicationCarrier,
    type ApplicationOperationBody,
    type ApplicationReadOptions,
} from "./application_functions.js";
import {
    CanonicalError,
    type CanonicalErrorKind,
    type Certainty,
} from "./canonical_error.js";
import {
    BrowserMediaPeer,
    type BrowserMediaConnection,
    type BrowserConnectionOptions,
} from "./browser_media.js";
import {
    BrowserMediaCapture,
    type BrowserMediaCaptureOptions,
} from "./browser_media_capture.js";
import { BrowserMediaRenderer } from "./browser_media_renderer.js";
import { problemKind, problemUncertain } from "./canonical_validation.js";
import { ConnectError, unsettledReadRefusal } from "./errors.js";
import {
    canonicalJson,
    parseCanonicalJson,
    jsonObject,
    type Json,
    type JsonObject,
} from "./uctp_json.js";
import { identifier, type Envelope, type Scope } from "./uctp_wire.js";
import type {
    SdkId,
    SdkRevision,
    ConversationId,
    IdentityId,
    ParticipantId,
    OperationId,
    SessionId,
    ConnectionId,
    StreamId,
    MessageId,
} from "./sdk_identity.js";
export type {
    SdkId,
    SdkRevision,
    ConversationId,
    IdentityId,
    ParticipantId,
    OperationId,
    SessionId,
    ConnectionId,
    StreamId,
    MessageId,
} from "./sdk_identity.js";

export class BrowserSdkError extends CanonicalError {
    /** The recorded end of this operation, with the server's reason. */
    readonly observation?: BrowserOperationSnapshot;
    constructor(
        kind: CanonicalErrorKind,
        certainty: Certainty,
        operation?: BrowserOperationReference,
        problem?: CanonicalError["problem"],
        observation?: BrowserOperationSnapshot,
    ) {
        super(kind, certainty, operation, problem);
        this.observation = observation;
        this.name = "BrowserSdkError";
    }
}
function invalid(): never {
    throw new BrowserSdkError("validation", "not-submitted");
}
export function sdkId<K extends string>(value: string): SdkId<K> {
    if (!identifier(value)) invalid();
    return value as SdkId<K>;
}
export function sdkRevision<K extends string>(value: number): SdkRevision<K> {
    if (!Number.isSafeInteger(value) || value < 0) invalid();
    return value as SdkRevision<K>;
}
function object(v: unknown): v is JsonObject {
    return jsonObject(v as Json);
}
function freeze<T>(v: T): T {
    if (v && typeof v === "object") {
        for (const child of Object.values(v)) freeze(child);
        Object.freeze(v);
    }
    return v;
}
function copy<T>(v: T): T {
    return parseCanonicalJson(
        new TextEncoder().encode(canonicalJson(v as Json, 1048576)),
        1048576,
    ) as T;
}
function boundedText(v: unknown, max = 256, empty = false): v is string {
    return (
        typeof v === "string" &&
        (empty || v.length > 0) &&
        new TextEncoder().encode(v).length <= max &&
        !/[\u0000-\u001f\u007f-\u009f]/.test(v)
    );
}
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
export type BrowserOperationState =
    | "accepted"
    | "preparing"
    | "ready"
    | "committing"
    | "completed"
    | "cancelled"
    | "failed"
    | "interrupted"
    | "unknown";
const states = new Set([
    "accepted",
    "preparing",
    "ready",
    "committing",
    "completed",
    "cancelled",
    "failed",
    "interrupted",
    "unknown",
]);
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
export type BrowserConsultationOperation =
    BrowserOperation<BrowserConsultationResult>;
export interface BrowserOperationKind<T> {
    readonly command: string;
    readonly [result]: (value: T) => T;
}
interface Kind<T> {
    command: string;
    scope: "root" | "conversation" | "session" | "connection" | "decision";
    decode: (
        value: Json,
        client: BrowserSdkClient,
        key: TransitionReference,
    ) => T;
}
const kinds = new WeakMap<object, Kind<unknown>>();
// An in-process reference must retain its independently checked decoder.
// Portable JSON uses restore(saved, expectedKind) after restart.
const referenceKinds = new WeakMap<
    object,
    {
        kind: BrowserOperationKind<unknown>;
        record?: string;
        verify?: ReturnType<typeof verifyMutation>;
    }
>();
function kind<T>(
    command: string,
    scope: Kind<T>["scope"],
    decode: Kind<T>["decode"],
): BrowserOperationKind<T> {
    const k = Object.freeze({ command }) as BrowserOperationKind<T>;
    kinds.set(k, { command, scope, decode } as Kind<unknown>);
    return k;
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
function numeric(v: unknown): v is number {
    return Number.isSafeInteger(v) && Number(v) >= 0;
}
function sessionView(
    v: Json,
    cid: string,
    malformed: () => never,
): BrowserSessionSnapshot {
    if (
        !object(v) || Object.keys(v).length !== 13 ||
        !identifier(v.id) ||
        v.conversation_id !== cid ||
        !boundedText(v.state, 64) ||
        !Array.isArray(v.media) ||
        v.media.length > 4 ||
        v.media.some(
            (m) =>
                typeof m !== "string" ||
                !["audio", "video", "screen", "data"].includes(m),
        ) ||
        new Set(v.media).size !== v.media.length ||
        !(v.intent === null || boundedText(v.intent)) ||
        !(v.capabilities_offer === null || object(v.capabilities_offer)) ||
        !Array.isArray(v.codec_preferences) ||
        v.codec_preferences.length > 32 ||
        v.codec_preferences.some((c) => !boundedText(c, 128)) ||
        typeof v.is_main !== "boolean" ||
        !numeric(v.revision) ||
        !numeric(v.topology_revision) ||
        !numeric(v.created_at) ||
        !numeric(v.updated_at) ||
        !(v.ended_reason === null || boundedText(v.ended_reason, 256, true))
    )
        return malformed();
    return freeze({
        id: v.id as SessionId,
        conversationId: cid as ConversationId,
        state: v.state,
        media: v.media as BrowserMedium[],
        intent: v.intent as string | null,
        capabilitiesOffer: v.capabilities_offer,
        codecPreferences: v.codec_preferences as string[],
        isMain: v.is_main,
        revision: v.revision as SdkRevision<"session">,
        topologyRevision: v.topology_revision as SdkRevision<"topology">,
        createdAt: v.created_at,
        updatedAt: v.updated_at,
        endedReason: v.ended_reason as string | null,
    });
}
function sessionReceipt(
    value: Json,
    key: BrowserOperationReference,
    bad: () => never,
) {
    if (
        !object(value) ||
        value.kind !== "session_control" ||
        !object(value.data)
    )
        return bad();
    const d = value.data;
    if (
        d.operation_id !== key.operationId ||
        (key.command === "session.update"
            ? ![
                  "participant-leave",
                  "role-change",
                  "medium-upgrade",
                  "codec-renegotiate",
              ].includes(String(d.action))
            : d.action !== key.command) ||
        !object(d.session)
    )
        return bad();
    const view = sessionView(d.session, key.scope.conversationId!, bad);
    if (view.id !== key.scope.sessionId) return bad();
    const reference = d.codec_reconciliation;
    if (reference !== undefined &&
        (key.command !== "session.update" || d.action !== "codec-renegotiate"))
        return bad();
    return { view, reference };
}
function sessionResult(
    value: Json,
    client: BrowserSdkClient,
    key: BrowserOperationReference,
): BrowserSession {
    const bad = () => current(client).malformed(key, "recorded");
    const { view, reference } = sessionReceipt(value, key, bad);
    if (reference === undefined)
        return new BrowserSession(client, view.conversationId, view.id, view);
    if (!object(reference) || Object.keys(reference).length !== 2 ||
        !identifier(reference.operation_id) || !identifier(reference.record_id) ||
        reference.operation_id === key.operationId || view.topologyRevision < 1)
        return bad();
    const work = client.operations.restore({
        schema: "connect-operation-reference/1",
        command: codecCommand,
        operation_id: reference.operation_id,
        scope: { conversation_id: view.conversationId, session_id: view.id },
        continuation: {
            kind: "codec-reconciliation", record_id: reference.record_id,
            policy_operation_id: key.operationId, policy_revision: view.topologyRevision,
        },
    }, client.operationKinds.session_codec_reconcile);
    return new BrowserSession(client, view.conversationId, view.id, view, undefined, work);
}
function decisionResult(
    value: Json,
    client: BrowserSdkClient,
    key: BrowserOperationReference,
): BrowserSessionDecision {
    const bad = () => current(client).malformed(key, "recorded");
    if (
        !object(value) ||
        value.kind !== "session_decision" ||
        !object(value.data)
    )
        return bad();
    const d = value.data;
    if (
        d.operation_id !== key.operationId ||
        d.conversation_id !== key.scope.conversationId ||
        d.session_id !== key.scope.sessionId ||
        d.state !==
            (key.command === "session.reject" ? "rejected" : "cancelled") ||
        !numeric(d.revision) ||
        !boundedText(d.reason, 256, true) ||
        !Number.isInteger(d.reason_code) ||
        Number(d.reason_code) < 0 ||
        Number(d.reason_code) > 65535
    )
        return bad();
    return freeze({
        session: client.conversations
            .byId(d.conversation_id as ConversationId)
            .sessions.byId(d.session_id as SessionId),
        state: d.state as "rejected" | "cancelled",
        reasonCode: d.reason_code as number,
        reason: d.reason,
        topologyRevision: d.revision as SdkRevision<"topology">,
    });
}
function connectionResult(
    value: Json,
    client: BrowserSdkClient,
    key: BrowserOperationReference,
): BrowserConnection {
    const bad = () => current(client).malformed(key, "recorded");
    if (!object(value)) return bad();
    let revision: SdkRevision<"stream"> | undefined;
    if (key.command === "connection.offer") {
        if (
            !numeric(value.stream_revision) ||
            value.stream_revision < 1 ||
            !Array.isArray(value.streams) ||
            !value.streams.length ||
            value.streams.length > 32 ||
            value.streams.some((v) => !identifier(v)) ||
            new Set(value.streams).size !== value.streams.length
        )
            return bad();
        revision = value.stream_revision as SdkRevision<"stream">;
        const s = current(client),
            local = s.local.get(key.scope.connectionId!);
        if (
            local &&
            local.offerOperation === key.operationId &&
            local.cid === key.scope.conversationId &&
            local.sid === key.scope.sessionId &&
            local.epoch === s.owner.status.physicalEpoch
        )
            local.revision = Math.max(local.revision ?? 0, revision);
    } else {
        if (
            value.ended !== true ||
            value.connection_id !== key.scope.connectionId
        )
            return bad();
        current(client).mediaPeer?.retireLocalConnection(
            key.scope.connectionId!,
        );
        current(client).local.get(key.scope.connectionId!)?.rtc?.close();
        current(client).local.delete(key.scope.connectionId!);
    }
    return new BrowserConnection(
        client,
        key.scope.conversationId as ConversationId,
        key.scope.sessionId as SessionId,
        key.scope.connectionId as ConnectionId,
        revision,
    );
}
function controlConnection(
    value: Json,
    client: BrowserSdkClient,
    key: BrowserOperationReference,
): BrowserConnection {
    if (
        !object(value) ||
        !numeric(value.stream_revision) ||
        value.stream_revision < 1
    )
        return current(client).malformed(key, "recorded");
    return new BrowserConnection(
        client,
        key.scope.conversationId as ConversationId,
        key.scope.sessionId as SessionId,
        key.scope.connectionId as ConnectionId,
        value.stream_revision as SdkRevision<"stream">,
    );
}
function observedControl<
    T extends BrowserConnectionUpdateReceipt | BrowserStreamSelectionReceipt,
>(value: T, client: BrowserSdkClient, key: BrowserOperationReference): T {
    const s = current(client),
        local = s.local.get(key.scope.connectionId!);
    if (
        local &&
        local.cid === key.scope.conversationId &&
        local.sid === key.scope.sessionId &&
        local.epoch === s.owner.status.physicalEpoch &&
        local.generation === value.connectionGeneration
    )
        local.revision = Math.max(local.revision ?? 0, value.streamRevision);
    return value;
}
function participantResult(
    v: Json,
    c: BrowserSdkClient,
    key: BrowserOperationReference,
): BrowserParticipant {
    const result = membershipResult(v, key, () =>
        current(c).malformed(key, "recorded"),
    );
    return new BrowserParticipant(
        c,
        key.scope.conversationId as ConversationId,
        result.snapshot.id,
        result.snapshot,
        result.revision,
    );
}
function transitionTopology(
    client: BrowserSdkClient,
    key: TransitionReference,
    value: {
        retained: readonly ConnectionId[];
        admitted: readonly ConnectionId[];
        retired: readonly ConnectionId[];
        topologyRevision: SdkRevision<"topology">;
        conversationRevision?: SdkRevision<"conversation">;
    },
): BrowserTopologyChange {
    const connection = (id: ConnectionId) =>
        new BrowserConnection(
            client,
            key.scope.conversationId as ConversationId,
            key.scope.sessionId as SessionId,
            id,
        );
    return freeze({
        retained: value.retained.map(connection),
        admitted: value.admitted.map(connection),
        retired: value.retired,
        topologyRevision: value.topologyRevision,
        ...(value.conversationRevision === undefined
            ? {}
            : { conversationRevision: value.conversationRevision }),
    });
}
function consultationResult(
    value: Json,
    client: BrowserSdkClient,
    key: TransitionReference,
): BrowserConsultationResult {
    const observed = consultationCompletion(value, key, () =>
        current(client).malformed(key, "recorded"),
    );
    return freeze({
        session: new BrowserSession(
            client,
            key.scope.conversationId as ConversationId,
            key.scope.sessionId as SessionId,
        ),
        ...transitionTopology(client, key, observed),
    });
}
function consultationReturnResult(
    value: Json,
    client: BrowserSdkClient,
    key: TransitionReference,
): BrowserSession {
    const observed = consultationCompletion(value, key, () =>
        current(client).malformed(key, "recorded"),
    );
    return new BrowserSession(
        client,
        key.scope.conversationId as ConversationId,
        key.scope.sessionId as SessionId,
        undefined,
        freeze({
            consultationRecordId: observed.consultationRecordId!,
            remoteContinuing: observed.remoteContinuing!,
            topology: transitionTopology(client, key, observed),
        }),
    );
}
function handoffResult(
    value: Json,
    client: BrowserSdkClient,
    key: TransitionReference,
): BrowserHandoffResult {
    const bad = () => current(client).malformed(key, "recorded"),
        observed = movementCompletion(value, key, bad);
    if (observed.kind !== "handoff") return bad();
    return freeze({
        ...transitionTopology(client, key, observed),
        ...(observed.roleChange === undefined
            ? {}
            : { roleChange: observed.roleChange }),
        ...(observed.conversationRolesNotApplied === undefined
            ? {}
            : {
                  conversationRolesNotApplied:
                      observed.conversationRolesNotApplied,
              }),
    });
}
function moveResult(
    value: Json,
    client: BrowserSdkClient,
    key: TransitionReference,
): BrowserMoveResult {
    const bad = () => current(client).malformed(key, "recorded"),
        observed = movementCompletion(value, key, bad);
    if (observed.kind !== "replacement") return bad();
    return freeze({
        connection: new BrowserConnection(
            client,
            key.scope.conversationId as ConversationId,
            key.scope.sessionId as SessionId,
            observed.connectionId,
        ),
        ...transitionTopology(client, key, observed),
        binding: observed.binding,
        activationState: observed.activationState,
    });
}
export const browserOperationKinds = Object.freeze({
    session_handoff: kind("session.handoff", "connection", handoffResult),
    connection_replace: kind("connection.replace", "connection", moveResult),
    session_consult: kind("session.consult", "connection", consultationResult),
    session_consult_return: kind(
        "session.consult.return",
        "connection",
        consultationReturnResult,
    ),
    operation_cancel: kind("operation.cancel", "decision", (v, c, key) =>
        operationDecisionResult(v, key, () =>
            current(c).malformed(key, "recorded"),
        ),
    ),
    operation_reconcile: kind("operation.reconcile", "decision", (v, c, key) =>
        operationDecisionResult(v, key, () =>
            current(c).malformed(key, "recorded"),
        ),
    ),
    connection_update: kind("connection.update", "connection", (v, c, k) =>
        observedControl(
            updateResult(v, k, controlConnection(v, c, k), () =>
                current(c).malformed(k, "recorded"),
            ),
            c,
            k,
        ),
    ),
    stream_subscribe: kind("stream.subscribe", "connection", (v, c, k) =>
        observedControl(
            selectionResult(v, k, controlConnection(v, c, k), () =>
                current(c).malformed(k, "recorded"),
            ),
            c,
            k,
        ),
    ),
    stream_unsubscribe: kind("stream.unsubscribe", "connection", (v, c, k) =>
        observedControl(
            selectionResult(v, k, controlConnection(v, c, k), () =>
                current(c).malformed(k, "recorded"),
            ),
            c,
            k,
        ),
    ),
    connection_offer: kind("connection.offer", "connection", connectionResult),
    connection_end: kind("connection.end", "connection", connectionResult),
    conversation_create: kind("conversation.create", "root", (v, c, k) => {
        if (
            !object(v) ||
            v.kind !== "conversation" ||
            !object(v.data) ||
            !identifier(v.data.id) ||
            !object(v.data.receipt) ||
            v.data.receipt.operation_id !== k.operationId
        )
            return current(c).malformed(k, "recorded");
        return c.conversations.byId(v.data.id as ConversationId);
    }),
    conversation_participant_add: kind(
        "conversation.participant.add",
        "conversation",
        participantResult,
    ),
    conversation_participant_update: kind(
        "conversation.participant.update",
        "conversation",
        participantResult,
    ),
    conversation_participant_remove: kind(
        "conversation.participant.remove",
        "conversation",
        participantResult,
    ),
    conversation_close: kind(
        "conversation.close",
        "conversation",
        (v, c, k) => {
            const bad = () => current(c).malformed(k, "recorded");
            if (!object(v) || v.kind !== "conversation") return bad();
            const cid = k.scope.conversationId as ConversationId;
            closedConversation(
                v.data,
                cid,
                k.operationId,
                current(c).tenant,
                bad,
            );
            return c.conversations.byId(cid);
        },
    ),
    message_read: kind("message.read", "conversation", (v, c, k) =>
        reportOutcome(v, k.scope.conversationId as ConversationId, () =>
            current(c).malformed(k, "recorded"),
        ),
    ),
    message_send: kind("message.send", "conversation", (v, c, k) =>
        messageResult(v, k, () => current(c).malformed(k, "recorded")),
    ),
    session_invite: kind("session.invite", "session", sessionResult),
    session_accept: kind("session.accept", "session", sessionResult),
    session_update: kind("session.update", "session", sessionResult),
    session_codec_reconcile: kind(codecCommand, "session", (value, client, key) => {
        const bad = () => current(client).malformed(key, "recorded");
        const context = key.continuation;
        if (context?.kind !== "codec-reconciliation") return bad();
        return codecOutcome(value, key.scope.sessionId, context, bad);
    }),
    session_end: kind("session.end", "session", sessionResult),
    session_reject: kind("session.reject", "session", decisionResult),
    session_cancel: kind("session.cancel", "session", decisionResult),
});
function descriptor<T>(k: BrowserOperationKind<T>): Kind<T> {
    const d = kinds.get(k);
    if (!d) invalid();
    return d as Kind<T>;
}
function reference<T>(
    saved: Json,
    k: BrowserOperationKind<T>,
): TransitionReference {
    const d = descriptor(k);
    if (
        !object(saved) ||
        Object.keys(saved).sort().join() !==
            (saved.continuation === undefined
                ? "command,operation_id,schema,scope"
                : "command,continuation,operation_id,schema,scope") ||
        saved.schema !== "connect-operation-reference/1" ||
        saved.command !== d.command ||
        !identifier(saved.operation_id) ||
        !object(saved.scope) ||
        Object.keys(saved.scope).some(
            (v) =>
                !["conversation_id", "session_id", "connection_id"].includes(v),
        )
    )
        invalid();
    const s = saved.scope;
    if (
        d.scope === "decision"
            ? s.connection_id !== undefined ||
              (s.conversation_id !== undefined &&
                  !identifier(s.conversation_id)) ||
              (s.session_id !== undefined &&
                  (!identifier(s.session_id) ||
                      s.conversation_id === undefined))
            : d.scope === "root"
              ? Object.keys(s).length !== 0
              : !identifier(s.conversation_id) ||
                (d.scope === "conversation"
                    ? s.session_id !== undefined
                    : !identifier(s.session_id)) ||
                (d.scope === "connection"
                    ? !identifier(s.connection_id)
                    : s.connection_id !== undefined)
    )
        invalid();
    const context = transitionContinuation(
        saved.continuation,
        {
            operationId: saved.operation_id,
            command: d.command,
            scope: { connectionId: s.connection_id as string | undefined },
        },
        invalid,
    );
    return freeze({
        ...(context === undefined
            ? {}
            : {
                  continuation: copy(
                      context as unknown as Json,
                  ) as unknown as BrowserTransitionContinuation,
              }),
        operationId: saved.operation_id,
        command: d.command,
        scope: {
            ...(s.conversation_id === undefined
                ? {}
                : { conversationId: s.conversation_id as string }),
            ...(s.session_id === undefined
                ? {}
                : { sessionId: s.session_id as string }),
            ...(s.connection_id === undefined
                ? {}
                : { connectionId: s.connection_id as string }),
        },
    });
}
function referenceJson(key: TransitionReference): JsonObject {
    if (!key || !object(key.scope)) invalid();
    return {
        schema: "connect-operation-reference/1",
        ...(key.continuation === undefined
            ? {}
            : { continuation: key.continuation as unknown as Json }),
        operation_id: key.operationId,
        command: key.command,
        scope: {
            ...(key.scope.conversationId === undefined
                ? {}
                : { conversation_id: key.scope.conversationId }),
            ...(key.scope.sessionId === undefined
                ? {}
                : { session_id: key.scope.sessionId }),
            ...(key.scope.connectionId === undefined
                ? {}
                : { connection_id: key.scope.connectionId }),
        },
    };
}
class Budget {
    readonly until: number;
    readonly signal?: AbortSignal;
    constructor(options: BrowserSdkRequestOptions) {
        if (
            !options ||
            !Number.isFinite(options.timeoutMs) ||
            options.timeoutMs < 1 ||
            options.timeoutMs > 60000
        )
            invalid();
        this.until = performance.now() + options.timeoutMs;
        this.signal = options.signal;
        this.options();
    }
    options(): RequestOptions {
        if (this.signal?.aborted)
            throw new BrowserSdkError("cancelled", "read-only");
        const left = this.until - performance.now();
        if (left < 1) throw new BrowserSdkError("deadline", "read-only");
        return { timeoutMs: left, signal: this.signal };
    }
    /** Until the operation moves, the signal aborts or this budget ends. */
    async news(moved: OperationNews, key: BrowserOperationReference): Promise<void> {
        const expires = moved.expiresAt ?? Infinity;
        await moved.next(
            Math.min(this.options().timeoutMs!, expires - Date.now()),
            this.signal,
        );
        if (this.signal?.aborted)
            throw new BrowserSdkError("cancelled", "read-only", key);
        if (performance.now() + 1 >= this.until)
            throw new BrowserSdkError("deadline", "read-only", key);
        if (Date.now() >= expires && !moved.changed)
            throw new BrowserSdkError("authentication", "read-only", key);
    }
}
function mutationRemainder(
    budget: Budget,
    key: BrowserOperationReference,
): BrowserSdkMutationOptions {
    try {
        return {
            operationId: key.operationId,
            ...budget.options(),
        } as BrowserSdkMutationOptions;
    } catch (error) {
        const failure = translated(error, "not-submitted");
        throw new BrowserSdkError(
            failure.kind,
            "not-submitted",
            key,
            failure.problem,
        );
    }
}
/** The key of a changing application call: the caller's own request id,
 * the operation's name and its Conversation, as the other packages tell it. */
function applicationKey(
    body: ApplicationOperationBody,
): BrowserOperationReference | undefined {
    const request = object(body.request) ? body.request : {},
        command = object(request.command) ? request.command : {},
        id = body.request_id ?? request.operation_id ?? command.request_id,
        cid =
            body.conversation_id ??
            request.conversation_id ??
            command.conversation_id;
    if (typeof id !== "string") return undefined;
    return Object.freeze({
        operationId: id,
        command: body.op,
        scope: Object.freeze(
            typeof cid === "string" ? { conversationId: cid } : {},
        ),
    }) as BrowserOperationReference;
}
/** How the browser client carries the application functions: one fetch to
 * the application address, under the sign-in the page's resolver supplies.
 * The same for WebTransport and WSS; the signed connection is not used. */
function applicationCarrier(client: BrowserSdkClient): ApplicationCarrier & {
    discovery(
        options: ApplicationReadOptions,
    ): Promise<BrowserTransportDiscovery>;
} {
    const run = async <T>(
        key: BrowserOperationReference | undefined,
        changing: boolean,
        options: ApplicationReadOptions,
        work: (
            reads: BrowserApplicationReads,
            options: { timeoutMs: number; signal?: AbortSignal },
            epoch: number,
            check: () => void,
            sending: () => void,
        ) => Promise<T>,
    ): Promise<T> => {
        const before = changing ? "not-submitted" : "read-only";
        let budget: Budget, s: State, peer: BrowserClient, epoch: number;
        try {
            budget = new Budget({
                timeoutMs: options?.timeoutMs,
                signal: options?.signal,
            });
            s = current(client);
            peer = s.peer;
            epoch = s.owner.status.physicalEpoch;
        } catch (error) {
            throw translated(error, before, key);
        }
        let sent = false;
        try {
            return await work(
                s.applicationReads,
                {
                    timeoutMs: budget.options().timeoutMs!,
                    signal: budget.signal,
                },
                epoch,
                () => s.observe(peer, epoch),
                () => {
                    sent = true;
                },
            );
        } catch (error) {
            throw translated(error, sent && changing ? "uncertain" : before, key);
        }
    };
    const address = (body: {
        conversationId: string;
        fileId: string;
        link?: unknown;
        requestId: string;
    }) =>
        Object.freeze({
            operationId: body.requestId,
            command: body.link ? "artifact_link_append" : "artifact_append",
            scope: Object.freeze({ conversationId: body.conversationId }),
        }) as BrowserOperationReference;
    const carrier: ApplicationCarrier & {
        discovery(
            options: ApplicationReadOptions,
        ): Promise<BrowserTransportDiscovery>;
    } = {
        operation: (body, changing, options) =>
            run(
                changing ? applicationKey(body) : undefined,
                changing,
                options,
                (reads, left, epoch, check, sending) =>
                    reads.operation(body, left, epoch, check, sending),
            ),
        download: (request, options) =>
            run(undefined, false, options, (reads, left, epoch, check) =>
                reads.download(request, left, epoch, check),
            ),
        upload: (request, options) =>
            run(
                address(request),
                true,
                options,
                (reads, left, epoch, check, sending) =>
                    reads.upload(request, left, epoch, check, sending),
            ),
        invalid: (): never => invalid(),
        protocol: (): never => {
            throw new BrowserSdkError("protocol", "read-only");
        },
        discovery: (options) =>
            run(undefined, false, options, (reads, left, epoch, check) =>
                reads.discovery(left, epoch, check),
            ),
    };
    return Object.freeze(carrier);
}
// The notice arrived after this call's command may have been written.
const retiredAfterSubmission = new WeakSet<BrowserSdkError>();
function translated(
    error: unknown,
    certainty: Certainty,
    key?: BrowserOperationReference,
): BrowserSdkError {
    if (error instanceof BrowserSdkError) {
        if (key && certainty === "uncertain" && retiredAfterSubmission.has(error))
            return new BrowserSdkError("authentication", "uncertain", key);
        if (key && !error.operation)
            return new BrowserSdkError(
                error.kind,
                error.certainty === "read-only" ? certainty : error.certainty,
                key,
                error.problem,
            );
        return error;
    }
    // A signed retirement refuses every read and every command not yet written.
    if (error instanceof BrowserAuthorityRetired)
        return new BrowserSdkError(
            "authentication",
            error.submitted && certainty === "uncertain" ? "uncertain" : "refused",
            key,
        );
    if (error instanceof ConnectError) {
        if (error.code === "media-denied")
            return new BrowserSdkError("application", certainty, key, {
                code: 403,
                category: "capture",
                reason: "permission_denied",
            });
        const kinds: Record<string, CanonicalErrorKind> = {
            timeout: "deadline",
            cancelled: "cancelled",
            protocol: "protocol",
            authentication: "authentication",
            forbidden: "authentication",
            unauthorized: "authentication",
            "invalid-request": "validation",
            configuration: "configuration",
            trust: "trust",
            conflict: "conflict",
            unsupported: "unsupported",
            "unsupported-feature": "unsupported",
            "unsupported-media-profile": "unsupported",
            media: "application",
            "media-failed": "application",
            "media-output-failed": "application",
            "media-input-failed": "application",
            "resync-required": "resync-required",
        };
        // A server problem maps by the shared table, as in every SDK: a read
        // stays read-only, and a command the server answered is uncertain
        // only when the problem says it may have happened.
        if (error.code === "refused" && error.problem !== undefined)
            return new BrowserSdkError(
                problemKind(error.problem),
                certainty === "read-only"
                    ? certainty
                    : problemUncertain(error.problem)
                      ? "uncertain"
                      : "refused",
                key,
                error.problem,
            );
        const kind: CanonicalErrorKind =
            error.code === "refused"
                ? "application"
                : (kinds[error.code] ?? "transport-uncertain");
        return new BrowserSdkError(
            kind,
            ["forbidden", "unauthorized"].includes(error.code)
                ? "refused"
                : certainty,
            key,
            error.problem,
        );
    }
    return new BrowserSdkError("protocol", certainty, key);
}
interface Snapshot {
    conversation: BrowserConversationSnapshot;
    sessions: Map<string, BrowserSessionSnapshot>;
    appearances: Map<string, JsonObject>;
    connections: Map<string, BrowserConnectionSnapshot>;
    streams: Map<string, BrowserStreamSnapshot>;
}
class State {
    readonly cleanup = new BrowserTasks();
    mediaPeer?: BrowserMediaPeer;
    local = new Map<
        string,
        {
            cid: ConversationId;
            sid: SessionId;
            epoch: number;
            ready: Promise<BrowserMediaConnection | BrowserRtcConnection>;
            rtc?: BrowserRtcConnection;
            control?: Promise<void>;
            revision?: number;
            offerOperation: string;
            generation: number;
            audio?: string;
            video?: string;
            screen?: string;
        }
    >();
    renderers = new Map<string, BrowserMediaRenderer | BrowserRenderHandle>();
    pending = new Map<string, object>();
    captures = new Map<string, object>();
    nativePeer(): BrowserMediaPeer {
        if (this.peer.controlTransport !== "webtransport")
            throw new BrowserSdkError("unsupported", "not-submitted");
        return (this.mediaPeer ??= new BrowserMediaPeer(this.peer, {
            audio: (binding, frame, native) => {
                const r = this.renderers.get(binding.connectionId);
                if (r instanceof BrowserMediaRenderer)
                    r.audio(binding, frame, native);
            },
            video: (binding, frame, native) => {
                const r = this.renderers.get(binding.connectionId);
                if (r instanceof BrowserMediaRenderer)
                    r.video(binding, frame, native);
            },
        }));
    }
    operationReconnect = new AbortController();
    readonly eventLeases = new BrowserEventLeases();
    readonly eventReaders = new Set<() => void>();
    readonly inbox = new BrowserInvitationInbox();
    invitationRead?: Promise<Snapshot>;
    invitationFailure?: BrowserSdkError;
    wake?: () => void;
    reader = false;
    stopEvents?: () => void;
    stopClose?: () => void;
    constructor(
        readonly owner: BrowserTransportClient,
        readonly tenant: string,
        readonly actor: string,
        readonly rtcConfiguration: BrowserRtcConfiguration,
        readonly applicationReads: BrowserApplicationReads,
        readonly nativeVideoFeedback: boolean,
    ) {}
    get peer(): BrowserClient {
        try {
            return this.owner.client;
        } catch (e) {
            throw translated(e, "read-only");
        }
    }
    malformed(
        key?: BrowserOperationReference,
        certainty: Certainty = "read-only",
    ): never {
        this.peer.close(
            new ConnectError("protocol", "Invalid typed browser response"),
        );
        throw new BrowserSdkError("protocol", certainty, key);
    }
    observe(peer: BrowserClient, epoch: number) {
        if (peer.retired(true)) {
            const error = new BrowserSdkError("authentication", "refused");
            retiredAfterSubmission.add(error);
            throw error;
        }
        // Losing the transport is not a cancellation by the caller.
        if (peer.lost)
            throw new BrowserSdkError("transport-uncertain", "read-only");
        if (
            peer.closed ||
            this.owner.status.physicalEpoch !== epoch ||
            this.peer !== peer
        )
            throw new BrowserSdkError("cancelled", "read-only");
    }
    retireMedia() {
        if (this.mediaPeer) this.cleanup.track(this.mediaPeer.shutdown(), true);
        this.mediaPeer = undefined;
        for (const local of this.local.values()) {
            this.cleanup.track(local.ready);
            if (local.control) this.cleanup.track(local.control);
            if (local.rtc) this.cleanup.track(local.rtc.shutdown(), true);
        }
        this.local.clear();
        this.pending.clear();
        for (const renderer of this.renderers.values()) {
            renderer.close();
            this.cleanup.track(renderer.finished);
        }
        this.renderers.clear();
        this.captures.clear();
    }
    watch() {
        this.retireMedia();
        this.stopEvents?.();
        this.stopClose?.();
        this.applicationReads.retire();
        for (const retire of this.eventReaders) retire();
        this.eventReaders.clear();
        this.inbox.clear();
        this.invitationRead = undefined;
        this.invitationFailure = undefined;
        const peer = this.peer,
            epoch = this.owner.status.physicalEpoch;
        const reconnect = this.operationReconnect;
        this.operationReconnect = new AbortController();
        reconnect.abort();
        this.stopClose = peer.onClose(() => {
            this.applicationReads.retire();
            for (const retire of this.eventReaders) retire();
            this.inbox.clear();
            this.invitationRead = undefined;
            this.wake?.();
        });
        this.stopEvents = peer.onEvent((frame) => {
            if (this.owner.status.physicalEpoch !== epoch || peer.closed)
                return;
            try {
                this.eventLeases.frame(peer, frame);
                if (this.inbox.record(frame, epoch)) this.wake?.();
            } catch (error) {
                this.invitationFailure = translated(error, "read-only");
                peer.close(error);
                this.wake?.();
            }
        });
    }
    async request(
        type: string,
        payload: JsonObject,
        scope: Scope,
        options: RequestOptions,
        key?: BrowserOperationReference,
    ): Promise<Envelope[]> {
        const peer = this.peer,
            epoch = this.owner.status.physicalEpoch;
        try {
            const frames = await peer.request(type, payload, scope, options);
            this.observe(peer, epoch);
            return frames;
        } catch (e) {
            throw translated(e, key ? "uncertain" : "read-only", key);
        }
    }
    async snapshot(
        cid: ConversationId, options: BrowserSdkRequestOptions,
        purpose: "shared" | "invitation" = "shared",
    ): Promise<Snapshot> {
        const budget = new Budget(options),
            peer = this.peer,
            epoch = this.owner.status.physicalEpoch;
        let page: string | undefined,
            cursor: string | undefined,
            revision: number | undefined,
            bytes = 0;
        const facts: JsonObject[] = [],
            pages = new Set<string>();
        // A snapshot refused because a change is still being saved is asked
        // again at most this often in all. The server waits for the save
        // inside each read, so no timer runs here.
        let unsettled = 3, retriedBusy = false;
        for (let i = 0; i < 256; i++) {
            let batch;
            for (;;) {
                try {
                    batch = await this.owner.recoverConversation(
                        { conversationId: cid, page, limit: 63 },
                        purpose === "invitation" ? invitationPageOptions(budget.options()) : budget.options(),
                    );
                    break;
                } catch (e) {
                    if (!retriedBusy && takeBusyRead(e)) {
                        this.observe(peer, epoch);
                        retriedBusy = true;
                        continue;
                    }
                    if (unsettled > 0 && unsettledReadRefusal(e)) {
                        unsettled--;
                        continue;
                    }
                    throw translated(e, "read-only");
                }
            }
            this.observe(peer, epoch);
            if (batch.kind !== "snapshot" || batch.frames.length !== 1)
                this.malformed();
            const body = batch.frames[0].payload;
            if (
                revision !== undefined &&
                (revision !== body.revision || cursor !== batch.cursor)
            )
                throw new BrowserSdkError("resync-required", "read-only");
            revision = Number(body.revision);
            cursor = batch.cursor;
            for (const item of body.items as Json[]) {
                if (
                    !object(item) ||
                    typeof item.kind !== "string" ||
                    !object(item.data)
                )
                    this.malformed();
                bytes += new TextEncoder().encode(canonicalJson(item)).length;
                if (bytes > 2 * 1048576)
                    throw new BrowserSdkError("resync-required", "read-only");
                facts.push(item);
            }
            if (!batch.hasMore) break;
            if (i === 255 || !batch.nextPage || pages.has(batch.nextPage))
                this.malformed();
            page = batch.nextPage;
            pages.add(page);
        }
        const participants: BrowserParticipantSnapshot[] = [],
            sessions = new Map<string, BrowserSessionSnapshot>(),
            appearances = new Map<string, JsonObject>(),
            connections = new Map<string, BrowserConnectionSnapshot>(),
            streams = new Map<string, BrowserStreamSnapshot>();
        let conversation: JsonObject | undefined;
        const memberIds = new Set();
        for (const item of facts) {
            const d = item.data as JsonObject;
            if (item.kind === "conversation") {
                if (
                    conversation ||
                    d.conversation_id !== cid ||
                    d.revision !== revision ||
                    typeof d.closed !== "boolean"
                )
                    this.malformed();
                conversation = d;
            } else if (item.kind === "participant") {
                const view = participantView(d, cid, () => this.malformed());
                if (memberIds.has(view.id)) this.malformed();
                memberIds.add(view.id);
                participants.push(view);
            } else if (item.kind === "session") {
                const s = sessionView(d, cid, () => this.malformed());
                if (sessions.has(s.id)) this.malformed();
                sessions.set(s.id, s);
            } else if (item.kind === "connection") {
                const c = connectionView(d, cid, () => this.malformed());
                if (connections.has(c.id)) this.malformed();
                connections.set(c.id, c);
            } else if (item.kind === "stream") {
                const v = streamView(d, cid, () => this.malformed());
                const key = JSON.stringify([v.sessionId, v.connectionId, v.id]);
                if (streams.has(key)) this.malformed();
                streams.set(key, v);
            } else if (item.kind === "session_participant") {
                if (
                    !identifier(d.session_id) ||
                    !identifier(d.participant_id) ||
                    !numeric(d.membership_epoch) ||
                    !boundedText(d.role, 128) ||
                    ![
                        "invited",
                        "joining",
                        "present",
                        "left",
                        "removed",
                    ].includes(String(d.state)) ||
                    !["undefined", "boolean"].includes(typeof d.alone)
                )
                    this.malformed();
                const id = d.session_id + ":" + d.participant_id;
                if (appearances.has(id)) this.malformed();
                appearances.set(id, freeze(copy(d)));
            }
        }
        if (!conversation || revision === undefined || cursor === undefined)
            this.malformed();
        budget.options();
        this.observe(peer, epoch);
        return {
            conversation: freeze({
                id: cid,
                revision: revision as SdkRevision<"conversation">,
                cursor,
                closed: conversation.closed as boolean,
                participants,
            }),
            sessions,
            appearances,
            connections,
            streams,
        };
    }
}
const clients = new WeakMap<BrowserSdkClient, State>();
function current(client: BrowserSdkClient): State {
    const s = clients.get(client);
    if (!s) invalid();
    return s;
}
function news(
    client: BrowserSdkClient,
    key: BrowserOperationReference,
    wants?: (state: unknown) => boolean,
): OperationNews {
    const s = current(client);
    return new OperationNews(
        () => {
            if (s.owner.status.state === "closed")
                throw new BrowserSdkError("cancelled", "read-only", key);
            try {
                const peer = s.owner.client;
                return peer.closed ? undefined : peer;
            } catch {
                // Reconnecting. The status read itself decides what that means.
                return undefined;
            }
        },
        key.operationId,
        wants,
        () => s.operationReconnect.signal,
    );
}
// Unknown wakes both waits for a fresh read. It cannot complete either wait.
const wakesCompletionWait = (state: unknown) =>
    state === "completed" || state === "failed" || state === "cancelled" || state === "unknown";
const operationRetirements = new WeakMap<object, (result: Json) => void>();
// Only the original authenticated operation observation populates this map.
// A caller-created snapshot/options object cannot select the additional MID.
const preparingReceiveReservations = new WeakMap<BrowserOperationSnapshot, Json>();
// Only the authenticated submit path can seed the first status comparison.
// Portable invitation references carry no record provenance.
let pinInvitationRecord: <T>(operation: BrowserOperation<T>, record: string) => void;
export class BrowserOperation<T> {
    readonly reference: BrowserSdkOperationReference<T>;
    #record?: string;
    static {
        pinInvitationRecord = (operation, record) => {
            operation.#record = record;
        };
    }
    #revision = -1;
    #receiveReservation?: Json;
    /** @internal Instances are supplied by SDK-owned mutation kinds. */
    constructor(
        private readonly client: BrowserSdkClient,
        ref: TransitionReference,
        private readonly kind: BrowserOperationKind<T>,
    ) {
        this.reference = reference(
            referenceJson(ref),
            kind,
        ) as BrowserSdkOperationReference<T>;
        referenceKinds.set(this.reference, {
            kind: kind as BrowserOperationKind<unknown>,
        });
        if (this.reference.continuation?.kind === "consultation")
            this.#record = this.reference.continuation.record_id;
        Object.freeze(this);
    }
    referenceJson(): Json {
        const saved = referenceJson(this.reference);
        if (
            this.reference.continuation?.kind === "consultation" &&
            this.#record
        )
            (saved.continuation as JsonObject) = {
                ...(saved.continuation as JsonObject),
                record_id: this.#record,
            };
        return copy(saved);
    }
    private async observation(
        options: BrowserSdkRequestOptions,
    ): Promise<{ snapshot: BrowserOperationSnapshot; result?: Json }> {
        const s = current(this.client);
        let value;
        try {
            value = await s.owner.recoverOperation(
                {
                    ...this.reference,
                    command:
                        this.reference.command === "conversation.create"
                            ? "create"
                            : this.reference.command === "message.send"
                              ? "send"
                              : this.reference.command === "conversation.close"
                                ? "close"
                                : this.reference.command === "message.read"
                                  ? "message_receipt"
                                  : this.reference.command,
                },
                new Budget(options).options(),
            );
        } catch (e) {
            throw translated(e, "read-only", this.reference);
        }
        if (
            typeof value.record_id !== "string" ||
            !identifier(value.record_id) ||
            (this.#record !== undefined && value.record_id !== this.#record) ||
            Number(value.revision) < this.#revision
        )
            s.malformed(this.reference);
        const context = this.reference.continuation;
        if (context?.kind === "codec-reconciliation") {
            if (value.record_id !== context.record_id ||
                value.expected_revision !== context.policy_revision ||
                !["accepted","preparing","completed","unknown","cancelled"].includes(String(value.state)))
                s.malformed(this.reference);
            if (value.state === "completed") {
                if (value.problem !== undefined) s.malformed(this.reference);
                codecOutcome(value.result as Json, this.reference.scope.sessionId, context,
                    () => s.malformed(this.reference, "recorded"));
            } else if (value.result !== undefined) s.malformed(this.reference);
        }
        if (transitionCommand(this.reference.command))
            transitionObservation(
                value as JsonObject,
                this.reference,
                undefined,
                () =>
                    s.malformed(
                        this.reference,
                        value.state === "completed" ? "recorded" : "read-only",
                    ),
            );
        this.#record = value.record_id as string;
        if (this.reference.continuation?.kind === "consultation")
            referenceKinds.get(this.reference)!.record = this.#record;
        this.#revision = Number(value.revision);
        if (
            value.native_replacement_prepared !== undefined &&
            (this.reference.command !== "connection.replace" ||
                typeof value.native_replacement_prepared !== "boolean")
        )
            s.malformed(this.reference);
        if (value.state === "completed" && value.result !== undefined) {
            referenceKinds.get(this.reference)?.verify?.(value.result as Json, () =>
                s.malformed(this.reference, "recorded"),
            );
            const completed = operationRetirements.get(this);
            operationRetirements.delete(this);
            completed?.(value.result as Json);
        } else if (["failed", "cancelled"].includes(value.state as string)) {
            operationRetirements.delete(this);
        }
        const snapshot: BrowserOperationSnapshot = freeze({
                key: this.reference,
                state: value.state as BrowserOperationState,
                revision: Number(value.revision),
                recordId: value.record_id as string,
                ...(value.native_replacement_prepared === undefined
                    ? {}
                    : {
                          replacementPrepared:
                              value.native_replacement_prepared as boolean,
                      }),
                ...(value.problem === undefined
                    ? {}
                    : { problem: copy(value.problem) }),
                ...(value.custody === undefined
                    ? {}
                    : { custody: value.custody as "held" | "released" }),
            });
        if (value.state === "preparing" && this.#receiveReservation !== undefined &&
            value.webrtc_video_receive_reservation === undefined)
            s.malformed(this.reference);
        if (value.webrtc_video_receive_reservation !== undefined) {
            if (this.reference.command !== "connection.replace")
                s.malformed(this.reference);
            const reservation = copy(value.webrtc_video_receive_reservation);
            if (this.#receiveReservation !== undefined &&
                canonicalJson(this.#receiveReservation) !== canonicalJson(reservation))
                s.malformed(this.reference);
            this.#receiveReservation ??= reservation;
            // A completed phase may retain its immutable historical intent.
            // Only a verified PREPARING snapshot can enable a fresh physical.
            if (value.state === "preparing") preparingReceiveReservations.set(snapshot, copy(reservation));
        }
        return {
            snapshot,
            ...(value.result === undefined
                ? {}
                : { result: copy(value.result) }),
        };
    }
    async status(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserOperationSnapshot> {
        return (await this.observation(options)).snapshot;
    }
    async #waitObservation(moved: OperationNews, budget: Budget) {
        for (;;) {
            if (!moved.follow()) {
                await budget.news(moved, this.reference);
                continue;
            }
            try {
                const observed = await this.observation(
                    budget.options() as BrowserSdkRequestOptions,
                );
                if (!moved.changed) return observed;
            } catch (error) {
                // A retired peer may reject a read before it can send a
                // notice. Reauthorize only on a different physical peer.
                if (
                    budget.signal?.aborted ||
                    !(error instanceof BrowserSdkError) ||
                    !(
                        ["cancelled", "transport-uncertain"].includes(error.kind) ||
                        // The old peer's notice, not a server refusal.
                        (error.kind === "authentication" && !error.problem)
                    ) ||
                    !moved.changed
                )
                    throw error;
            }
        }
    }
    async wait(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserCompletion<T>> {
        const budget = new Budget(options),
            moved = news(this.client, this.reference, wakesCompletionWait);
        try {
            for (;;) {
                const o = await this.#waitObservation(moved, budget);
                if (o.snapshot.state === "completed") {
                    if (o.result === undefined)
                        throw new BrowserSdkError(
                            "receipt-unavailable",
                            "recorded",
                            this.reference,
                        );
                    const value = descriptor(this.kind).decode(
                        o.result,
                        this.client,
                        this.reference,
                    );
                    budget.options();
                    return Object.freeze({ snapshot: o.snapshot, value });
                }
                if (["failed", "cancelled"].includes(o.snapshot.state))
                    throw ended(o.snapshot);
                await budget.news(moved, this.reference);
            }
        } finally {
            moved.close();
        }
    }
    async waitUntilReady(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserOperationSnapshot> {
        const budget = new Budget(options),
            moved = news(this.client, this.reference, (state) =>
                wakesCompletionWait(state) || state === "ready" || state === "committing");
        try {
            for (;;) {
                const { snapshot: s } = await this.#waitObservation(moved, budget);
                if (["ready", "committing", "completed"].includes(s.state))
                    return s;
                if (["failed", "cancelled"].includes(s.state))
                    throw ended(s);
                await budget.news(moved, this.reference);
            }
        } finally {
            moved.close();
        }
    }
    async returnToRetained(
        this: BrowserOperation<BrowserConsultationResult>,
        input: { readonly expectedTopologyRevision: SdkRevision<"topology"> },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserSession>> {
        fields(options, ["timeoutMs", "signal", "operationId"], invalid);
        const context = this.reference.continuation,
            key: BrowserOperationReference = {
                operationId: options.operationId,
                command: "session.consult.return",
                scope: this.reference.scope,
            };
        const invalidReturn = () => {
            throw new BrowserSdkError("validation", "not-submitted", key);
        };
        fields(input, ["expectedTopologyRevision"], invalidReturn);
        const expectedTopologyRevision = input.expectedTopologyRevision;
        if (
            referenceKinds.get(this.reference)?.kind !==
                browserOperationKinds.session_consult ||
            this.reference.command !== "session.consult" ||
            context?.kind !== "consultation" ||
            !identifier(options.operationId) ||
            options.operationId === this.reference.operationId ||
            !Number.isSafeInteger(expectedTopologyRevision) ||
            expectedTopologyRevision < 0 ||
            expectedTopologyRevision >= Number.MAX_SAFE_INTEGER
        )
            return invalidReturn();
        let budget: Budget, record: string;
        try {
            budget = new Budget(options);
            record =
                context!.kind === "consultation"
                    ? (context!.record_id ??
                      this.#record ??
                      (
                          await this.status(
                              budget.options() as BrowserSdkRequestOptions,
                          )
                      ).recordId!)
                    : invalidReturn();
            if (!identifier(record))
                throw new BrowserSdkError("receipt-unavailable", "read-only");
            budget.options();
        } catch (error) {
            const failure = translated(error, "not-submitted");
            throw new BrowserSdkError(
                failure.kind,
                "not-submitted",
                key,
                failure.problem,
            );
        }
        const scope = {
            cid: this.reference.scope.conversationId,
            sid: this.reference.scope.sessionId,
            connid: this.reference.scope.connectionId,
            expected_revision: expectedTopologyRevision,
        };
        return this.client[submit](
            browserOperationKinds.session_consult_return,
            {
                consultation_record_id: record!,
                retained_connid: context!.retained_connection_id,
            },
            scope,
            mutationRemainder(budget!, key),
            scope,
            {
                kind: "consultation-return",
                retained_connection_id: context!.retained_connection_id,
                consultation_record_id:
                    record! as import("./browser_sdk_consultations.js").BrowserOperationRecordId,
            },
        );
    }
    cancel(
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserDecisionReceipt>> {
        return this.decide(
            browserOperationKinds.operation_cancel,
            undefined,
            options,
        );
    }
    reconcile(
        input: {
            readonly outcome: "completed" | "cancelled" | "failed";
            readonly evidenceId: string;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserDecisionReceipt>> {
        if (this.reference.command === codecCommand)
            throw new BrowserSdkError("unsupported", "not-submitted");
        fields(input, ["outcome", "evidenceId"], invalid);
        if (
            !["completed", "cancelled", "failed"].includes(input.outcome) ||
            !identifier(input.evidenceId)
        )
            invalid();
        return this.decide(
            browserOperationKinds.operation_reconcile,
            { outcome: input.outcome, evidence_id: input.evidenceId },
            options,
        );
    }
    /** End what the server still holds for a telephone call that it lost in a
     * restart. The recorded outcome stays and nothing is sent to the phone. */
    releaseLostCall(
        input: {
            /** The revision of the call that this decision was made for. */
            readonly expectedRevision: number;
            /** What the caller knows about the call, 1 to 512 bytes. */
            readonly attestation: string;
            /** The call was dialled without a ring limit. */
            readonly withoutRingLimit?: boolean;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserDecisionReceipt>> {
        if (this.reference.command === codecCommand)
            throw new BrowserSdkError("unsupported", "not-submitted");
        fields(
            input,
            ["expectedRevision", "attestation", "withoutRingLimit"],
            invalid,
        );
        if (
            !Number.isSafeInteger(input.expectedRevision) ||
            input.expectedRevision < 0 ||
            typeof input.attestation !== "string" ||
            !input.attestation ||
            new TextEncoder().encode(input.attestation).length > 512 ||
            /[\x00-\x1f\x7f-\x9f]/u.test(input.attestation) ||
            (input.withoutRingLimit !== undefined &&
                typeof input.withoutRingLimit !== "boolean")
        )
            invalid();
        return this.decide(
            browserOperationKinds.operation_reconcile,
            {
                outcome: "unresolved",
                release: {
                    expected_revision: input.expectedRevision,
                    attestation: input.attestation,
                    ...(input.withoutRingLimit
                        ? { without_ring_limit: true }
                        : {}),
                },
            },
            options,
        );
    }
    private decide(
        kind: BrowserOperationKind<BrowserDecisionReceipt>,
        reconciliation: JsonObject | undefined,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserDecisionReceipt>> {
        fields(options, ["timeoutMs", "signal", "operationId"], invalid);
        const target = this.reference,
            body = { operation_id: target.operationId, ...reconciliation };
        return this.client[submit](
            kind,
            body,
            {
                cid: target.scope.conversationId,
                sid: target.scope.sessionId,
                connid: target.scope.connectionId,
            },
            options,
            { cid: target.scope.conversationId, sid: target.scope.sessionId },
        );
    }
}
/** Local exposed interfaces only; permission and negotiated media are separate. */
export const browserSdkFeatures = Object.freeze({
    originalIdOperations: "original-id-operations",
    durableEvents: "durable-events",
    incomingInvitations: "incoming-invitations",
    messageReceipts: "message-receipts",
    applicationFunctions: "application-functions",
    rawCanonical: "raw-canonical",
});
export interface BrowserSdkCapabilitySnapshot {
    readonly profile: "connect/2";
    readonly runtimeRole: "browser";
    readonly selectedTransport: BrowserTransportState["selectedTransport"] &
        string;
    readonly fallbackReason?: BrowserTransportState["fallbackReason"];
    readonly features: ReadonlySet<string>;
}
export interface BrowserSdkCapabilities {
    refresh(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserSdkCapabilitySnapshot>;
    require(feature: string, options: BrowserSdkRequestOptions): Promise<void>;
}
function featureSet(values: string[]): ReadonlySet<string> {
    const set = new Set(values.sort());
    const result: ReadonlySet<string> = Object.freeze({
        get size() {
            return set.size;
        },
        has: (value: string) => set.has(value),
        entries: () => set.entries(),
        keys: () => set.keys(),
        values: () => set.values(),
        [Symbol.iterator]: () => set.values(),
        forEach: (
            callback: (
                value: string,
                key: string,
                owner: ReadonlySet<string>,
            ) => void,
            thisArg?: unknown,
        ) =>
            set.forEach((value) =>
                callback.call(thisArg, value, value, result),
            ),
    });
    return result;
}
/** A recorded end is the caller's own cancellation, or a failure whose reason
 * is in the observation. */
function ended(snapshot: BrowserOperationSnapshot): BrowserSdkError {
    return new BrowserSdkError(
        snapshot.state === "cancelled" ? "cancelled" : "application",
        "recorded",
        snapshot.key,
        undefined,
        snapshot,
    );
}
const submit = Symbol("submit");
const applicationOf = Symbol("application");
export class BrowserSdkClient {
    readonly role = "browser" as const;
    readonly operationKinds = browserOperationKinds;
    readonly raw: BrowserRawCanonical = createBrowserRaw({
        error: (kind, certainty, key) =>
            new BrowserSdkError(kind, certainty, key),
        perform: async (value, scope, options, key) => {
            let budget: Budget;
            try {
                fields(options, ["timeoutMs", "signal"], invalid);
                budget = new Budget(options);
            } catch (error) {
                const failure = translated(
                    error,
                    key ? "not-submitted" : "read-only",
                    key,
                );
                throw failure;
            }
            const s = current(this);
            let peer: BrowserClient;
            try {
                peer = s.peer;
            } catch (error) {
                const failure = translated(
                    error,
                    key ? "not-submitted" : "read-only",
                    key,
                );
                throw failure;
            }
            const epoch = s.owner.status.physicalEpoch;
            try {
                const pending = peer.begin(value.type, value.payload, scope, {
                        ...budget.options(),
                        validateCanonical: true,
                    }),
                    frames = await pending.response;
                s.observe(peer, epoch);
                budget.options();
                return {
                    requestId: pending.id,
                    frames,
                    check: () => {
                        try {
                            s.observe(peer, epoch);
                            budget.options();
                        } catch (error) {
                            throw translated(
                                error,
                                key ? "uncertain" : "read-only",
                                key,
                            );
                        }
                    },
                    retire: () =>
                        peer.close(
                            new ConnectError(
                                "protocol",
                                "Invalid frozen canonical response",
                            ),
                        ),
                };
            } catch (error) {
                throw translated(error, key ? "uncertain" : "read-only", key);
            }
        },
    });
    // Named application HTTP functions (docs/SDK.md). They need
    // `resolveApplicationRead`; without it each call is refused as
    // `unsupported` before anything is sent.
    readonly #application = applicationCarrier(this);
    readonly #named = applicationClientFunctions(this.#application);
    readonly availability = this.#named.availability;
    readonly contacts = this.#named.contacts;
    readonly inbox = this.#named.inbox;
    readonly tasks = this.#named.tasks;
    readonly resolve = this.#named.resolve;
    readonly capabilitiesOf = this.#named.capabilitiesOf;
    readonly browserBinding = this.#named.browserBinding;
    readonly health = this.#named.health;
    readonly membershipInvitations = this.#named.membershipInvitations;
    /** The transports this deployment offers, from `GET /v2/discovery`
     * under the page's application sign-in. One request. */
    discoverTransports(
        options: ApplicationReadOptions,
    ): Promise<BrowserTransportDiscovery> {
        if (
            !options ||
            typeof options !== "object" ||
            Object.keys(options).some(
                (k) => k !== "timeoutMs" && k !== "signal",
            )
        )
            invalid();
        return this.#application.discovery(options);
    }
    /** Internal to owned handles. */
    [applicationOf](): ApplicationCarrier {
        return this.#application;
    }
    readonly capabilities: BrowserSdkCapabilities = Object.freeze({
        refresh: async (
            options: BrowserSdkRequestOptions,
        ): Promise<BrowserSdkCapabilitySnapshot> => {
            const budget = new Budget(options),
                s = current(this),
                transport = s.owner.status;
            if (s.owner.retired) void s.peer;
            if (transport.state !== "connected" || !transport.selectedTransport)
                throw new BrowserSdkError("cancelled", "read-only");
            const expiresAt = s.peer.authenticationExpiresAt;
            if (expiresAt === undefined || !(expiresAt > Date.now()))
                throw new BrowserSdkError("authentication", "read-only");
            const features = [
                browserSdkFeatures.originalIdOperations,
                browserSdkFeatures.durableEvents,
                browserSdkFeatures.incomingInvitations,
                browserSdkFeatures.rawCanonical,
            ] as string[];
            if (s.applicationReads.resolve)
                features.push(
                    browserSdkFeatures.messageReceipts,
                    browserSdkFeatures.applicationFunctions,
                );
            budget.options();
            return Object.freeze({
                profile: "connect/2",
                runtimeRole: "browser",
                selectedTransport: transport.selectedTransport,
                ...(transport.fallbackReason
                    ? { fallbackReason: transport.fallbackReason }
                    : {}),
                features: featureSet(features),
            });
        },
        require: async (
            feature: string,
            options: BrowserSdkRequestOptions,
        ): Promise<void> => {
            if (
                typeof feature !== "string" ||
                !/^[a-z0-9-]{1,128}$/.test(feature)
            )
                invalid();
            const budget = new Budget(options),
                s = current(this),
                peer = s.peer,
                epoch = s.owner.status.physicalEpoch;
            const snapshot = await this.capabilities.refresh({
                timeoutMs: budget.options().timeoutMs!,
                signal: budget.signal,
            });
            budget.options();
            s.observe(peer, epoch);
            if (!snapshot.features.has(feature))
                throw new BrowserSdkError("unsupported", "read-only");
        },
    });
    readonly conversations = {
        list: canonicalConversationList<BrowserSdkRequestOptions>(
            this.#application,
            (envelope, options) =>
                this.raw.request(this.raw.validate(envelope as Json), options),
        ),
        byId: (id: ConversationId) => {
            sdkId(id);
            return new BrowserConversation(this, id);
        },
        create: (
            input: {
                policy: "persistent" | "ephemeral";
                participants: readonly IdentityId[];
                idleCloseSeconds?: number;
                metadata?: Json;
            },
            options: BrowserSdkMutationOptions,
        ) => {
            if (
                !input ||
                !["persistent", "ephemeral"].includes(input.policy) ||
                !Array.isArray(input.participants) ||
                input.participants.length > 128
            )
                invalid();
            const identities = new Set();
            const participants = input.participants.map((p) => {
                sdkId(p);
                if (identities.has(p)) invalid();
                identities.add(p);
                return { identity_id: p, role: "participant" };
            });
            const idle =
                input.idleCloseSeconds ??
                (input.policy === "ephemeral" ? 60 : undefined);
            if (
                idle !== undefined &&
                (!Number.isInteger(idle) || idle < 1 || idle > 604800)
            )
                invalid();
            return this[submit](
                browserOperationKinds.conversation_create,
                {
                    tenant_id: current(this).tenant,
                    policy: input.policy,
                    initial_participants: participants,
                    ...(idle === undefined ? {} : { idle_close_secs: idle }),
                    ...(input.metadata === undefined
                        ? {}
                        : { metadata: input.metadata }),
                },
                {},
                options,
            );
        },
    };
    readonly operations = {
        restore: <T>(saved: Json, k: BrowserOperationKind<T>) => {
            let captured: Json;
            try {
                captured = parseCanonicalJson(
                    new TextEncoder().encode(canonicalJson(saved, 4096)),
                    4096,
                );
            } catch {
                return invalid();
            }
            return new BrowserOperation(this, reference(captured, k), k);
        },
        recover: <T>(
            ref: BrowserSdkOperationReference<T>,
        ): BrowserOperation<T> => {
            const provenance = referenceKinds.get(ref);
            if (!provenance) invalid();
            const saved = referenceJson(ref);
            if (provenance.record !== undefined)
                saved.continuation = {
                    ...(saved.continuation as JsonObject),
                    record_id: provenance.record,
                };
            const recovered = this.operations.restore(
                saved,
                provenance.kind as BrowserOperationKind<T>,
            );
            referenceKinds.get(recovered.reference)!.verify = provenance.verify;
            return recovered;
        },
    };
    private constructor(s: State) {
        clients.set(this, s);
        s.watch();
    }
    static async connect(
        options: BrowserSdkClientOptions,
    ): Promise<BrowserSdkClient> {
        sdkId(options.tenantId);
        if (
            options.nativeVideoFeedback !== undefined &&
            typeof options.nativeVideoFeedback !== "boolean"
        )
            invalid();
        const nativeVideoFeedback = options.nativeVideoFeedback === true;
        if (
            options.resolveApplicationRead !== undefined &&
            typeof options.resolveApplicationRead !== "function"
        )
            invalid();
        const applicationReads = new BrowserApplicationReads(
            options.resolveApplicationRead,
            options.identityId,
            options.deviceId,
        );
        const tenant = options.tenantId,
            actor = options.identityId;
        let media: BrowserRtcConfiguration;
        try {
            media =
                browserIceConfiguration(
                    options.media?.iceServers,
                    options.media?.iceTransportPolicy,
                ) ?? {};
        } catch (error) {
            throw translated(error, "not-submitted");
        }
        try {
            return new BrowserSdkClient(
                new State(
                    await BrowserTransportClient.connect(options),
                    tenant,
                    actor,
                    media,
                    applicationReads,
                    nativeVideoFeedback,
                ),
            );
        } catch (error) {
            throw translated(error, "not-submitted");
        }
    }

    get transport() {
        return current(this).owner.status;
    }
    /** Renew reachability on this physical peer using its current signed session.
     * Does not refresh credentials, extend authentication expiry, reconnect,
     * or retry. Applications own the cadence and stop it before closing. */
    async keepAlive(options: BrowserSdkRequestOptions): Promise<void> {
        try {
            fields(options, ["timeoutMs", "signal"], invalid);
            if (
                options.signal !== undefined &&
                !(options.signal instanceof AbortSignal)
            )
                invalid();
            const budget = new Budget(options),
                s = current(this),
                peer = s.peer,
                epoch = s.owner.status.physicalEpoch;
            if (!(Number(peer.authenticationExpiresAt) > Date.now()))
                throw new BrowserSdkError("authentication", "read-only");
            await peer.keepAlive(budget.options());
            s.observe(peer, epoch);
            budget.options();
        } catch (error) {
            throw translated(error, "read-only");
        }
    }
    async reconnect(
        options: Parameters<BrowserTransportClient["reconnect"]>[0] = {},
    ): Promise<void> {
        const s = current(this);
        try {
            await s.owner.reconnect(options);
            s.watch();
        } catch (error) {
            throw translated(error, "not-submitted");
        }
    }
    async close(options: BrowserSdkRequestOptions): Promise<void> {
        // Validate first, but a cancelled wait must still retire every owner.
        const budget = new Budget({ timeoutMs: options?.timeoutMs });
        const signal = options.signal;
        if (signal !== undefined && !(signal instanceof AbortSignal)) invalid();
        const s = current(this);
        s.retireMedia();
        s.cleanup.track(s.owner.shutdown(), true);
        s.operationReconnect.abort();
        s.cleanup.track(s.applicationReads.retire(), true);
        for (const retire of s.eventReaders) retire();
        s.eventReaders.clear();
        s.stopEvents?.();
        s.stopClose?.();
        s.inbox.clear();
        s.invitationRead = undefined;
        s.wake?.();
        await boundedLocal(s.cleanup.join(), {
            timeoutMs: budget.options().timeoutMs!,
            signal,
        });
    }
    async [submit]<T>(
        k: BrowserOperationKind<T>,
        body: JsonObject,
        scope: Scope,
        options: BrowserSdkMutationOptions,
        recordScope: Scope = scope,
        continuation?: BrowserTransitionContinuation,
    ): Promise<BrowserOperation<T>> {
        const d = descriptor(k);
        if (!options || !identifier(options.operationId)) invalid();
        let key = reference(
            referenceJson({
                ...(continuation === undefined ? {} : { continuation }),
                operationId: options.operationId,
                command: d.command,
                scope: {
                    ...(recordScope.cid === undefined
                        ? {}
                        : { conversationId: recordScope.cid }),
                    ...(recordScope.sid === undefined
                        ? {}
                        : { sessionId: recordScope.sid }),
                    ...(recordScope.connid === undefined
                        ? {}
                        : { connectionId: recordScope.connid }),
                },
            }),
            k,
        );
        let budget: Budget;
        try {
            budget = new Budget(options);
        } catch (error) {
            throw translated(error, "not-submitted", key);
        }
        const captured = copy(body);
        if (d.scope === "decision" && key.operationId === captured.operation_id)
            throw new BrowserSdkError("validation", "not-submitted", key);
        let control: ReturnType<BrowserMediaPeer["beginControl"]> | undefined;
        try {
            const s = current(this),
                peer = s.peer,
                epoch = s.owner.status.physicalEpoch;
            const local =
                scope.connid === undefined
                    ? undefined
                    : s.local.get(scope.connid);
            let frames: Envelope[];
            if (
                peer.controlTransport === "webtransport" &&
                local &&
                [
                    "connection.update",
                    "stream.subscribe",
                    "stream.unsubscribe",
                ].includes(d.command)
            ) {
                if (
                    local.cid !== scope.cid ||
                    local.sid !== scope.sid ||
                    local.epoch !== epoch
                )
                    throw new BrowserSdkError(
                        "receipt-unavailable",
                        "not-submitted",
                        key,
                    );
                await boundedLocal(
                    local.ready,
                    budget.options() as BrowserSdkRequestOptions,
                );
                s.observe(peer, epoch);
                control = s
                    .nativePeer()
                    .beginControl(
                        scope.connid!,
                        key.operationId,
                        d.command as
                            | "connection.update"
                            | "stream.subscribe"
                            | "stream.unsubscribe",
                        captured,
                        scope.expected_revision!,
                        budget.options(),
                    );
                const pending = Promise.allSettled([
                    local.control ?? Promise.resolve(),
                    control.ready,
                ]).then(() => {});
                local.control = pending;
                void pending
                    .finally(() => {
                        if (local.control === pending)
                            local.control = undefined;
                    })
                    .catch(() => {});
                frames = await control.response;
                s.observe(peer, epoch);
            } else
                frames = await s.request(
                    d.command,
                    captured,
                    { ...scope, operation_id: key.operationId },
                    budget.options(),
                    key,
                );
            const updates = frames.filter(
                (f) => f.type === "operation.updated",
            );
            let verify: ReturnType<typeof verifyMutation> | undefined;
            if (
                d.command === "message.read" ||
                d.command === "conversation.close"
            ) {
                verify = verifyMutation(
                    frames,
                    key.scope.conversationId as ConversationId,
                    key.operationId,
                    s.tenant,
                    d.command,
                    captured,
                    () => s.malformed(key, "uncertain"),
                );
            } else if (d.command === "message.send") {
                const ack = frames.find((f) => f.type === "ack");
                if (
                    !ack ||
                    ack.cid !== scope.cid ||
                    ack.sid !== undefined ||
                    ack.connid !== undefined ||
                    !object(ack.payload.details)
                )
                    current(this).malformed(key, "uncertain");
                const accepted = messageResult(ack!.payload.details, key, () =>
                    current(this).malformed(key, "uncertain"),
                );
                if (accepted.messageId !== captured.msg_id)
                    current(this).malformed(key, "uncertain");
            } else if (d.scope !== "root") {
                if (
                    updates.length !== 1 ||
                    updates[0].cid !== scope.cid ||
                    updates[0].sid !== scope.sid ||
                    updates[0].connid !== scope.connid ||
                    updates[0].payload.operation_id !== key.operationId ||
                    !states.has(String(updates[0].payload.state)) ||
                    !numeric(updates[0].payload.revision)
                )
                    current(this).malformed(key, "uncertain");
            } else {
                const ack = frames.find((f) => f.type === "ack"),
                    details = ack?.payload.details;
                if (
                    !object(details) ||
                    !object(details.conversation) ||
                    !identifier(details.conversation.id) ||
                    !object(details.conversation.receipt) ||
                    details.conversation.receipt.operation_id !==
                        key.operationId
                )
                    current(this).malformed(key, "uncertain");
            }
            let invitationRecord: string | undefined;
            // The signed admission echoes null on creation. An existing
            // Session advances the asserted revision once, including zero.
            if (d.command === "session.invite") {
                const bad = () => s.malformed(key, "uncertain");
                const update = updates[0].payload;
                if (
                    frames.length !== 2 ||
                    frames[0] !== updates[0] ||
                    !identifier(update.record_id) ||
                    update.command_type !== key.command ||
                    update.expected_revision !== (scope.expected_revision ?? null) ||
                    update.state !== "completed" ||
                    update.problem !== undefined
                )
                    bad();
                const { view } = sessionReceipt(update.result, key, bad);
                if (scope.expected_revision !== undefined &&
                    view.topologyRevision !== scope.expected_revision + 1)
                    bad();
                invitationRecord = update.record_id as string;
            }
            if (transitionCommand(d.command)) {
                const bad = () => current(this).malformed(key, "uncertain");
                if (frames.length !== 2) bad();
                transitionObservation(
                    updates[0].payload,
                    key,
                    scope.expected_revision,
                    bad,
                );
                if (key.continuation?.kind === "consultation")
                    key = reference(
                        {
                            ...referenceJson(key),
                            continuation: {
                                ...key.continuation,
                                record_id: updates[0].payload.record_id,
                            } as unknown as Json,
                        },
                        k,
                    );
            }
            if (d.scope === "decision") {
                const bad = () => current(this).malformed(key, "uncertain"),
                    update = updates[0];
                if (
                    frames.length !== 2 ||
                    !update ||
                    update.payload.state !== "completed" ||
                    update.payload.problem !== undefined ||
                    (update.operation_id !== undefined &&
                        update.operation_id !== key.operationId) ||
                    update.expected_revision !== undefined
                )
                    bad();
                const result = operationDecisionResult(
                    update.payload.result,
                    key,
                    bad,
                );
                if (
                    result.target !== captured.operation_id ||
                    // The server names the attestation that it stored.
                    (captured.outcome === "unresolved"
                        ? result.disposition !== "custody_released"
                        : result.evidenceId !== captured.evidence_id)
                )
                    bad();
            }
            if (d.command.startsWith("conversation.participant.")) {
                const bad = () => current(this).malformed(key, "uncertain");
                if (updates[0]?.payload.state !== "completed") bad();
                const result = membershipResult(
                    updates[0].payload.result,
                    key,
                    bad,
                );
                const notices = frames.filter(
                    (f) => f.type === "conversation.participant.changed",
                );
                const action =
                    d.command === "conversation.participant.add"
                        ? "added"
                        : d.command === "conversation.participant.update"
                          ? "updated"
                          : "removed";
                if (
                    (captured.participant_id !== undefined &&
                        result.snapshot.id !== captured.participant_id) ||
                    (captured.identity_id !== undefined &&
                        result.snapshot.identityId !== captured.identity_id) ||
                    notices.length !== 1 ||
                    notices[0].cid !== scope.cid ||
                    notices[0].sid !== undefined ||
                    notices[0].connid !== undefined ||
                    notices[0].operation_id !== key.operationId ||
                    notices[0].expected_revision !== undefined ||
                    notices[0].payload.kind !== action ||
                    notices[0].payload.participant_id !== result.snapshot.id ||
                    notices[0].payload.membership_epoch !==
                        result.snapshot.membershipEpoch
                )
                    bad();
            }
            budget.options();
            // Only the submitting Operation can retire its captured local owner.
            // Restored references retain observations without physical custody.
            const completed =
                local &&
                scope.connid &&
                ["session.handoff", "connection.replace"].includes(d.command)
                    ? (result: Json) => {
                          if (
                              !object(result) ||
                              !Array.isArray(result.retired_connection_ids) ||
                              !result.retired_connection_ids.includes(
                                  scope.connid!,
                              ) ||
                              s.peer !== peer ||
                              s.owner.status.physicalEpoch !== epoch ||
                              s.local.get(scope.connid!) !== local
                          )
                              return;
                          s.mediaPeer?.retireLocalConnection(scope.connid!);
                          local.rtc?.close();
                          s.local.delete(scope.connid!);
                      }
                    : undefined;
            const operation = new BrowserOperation(this, key, k);
            if (invitationRecord !== undefined)
                pinInvitationRecord(operation, invitationRecord);
            if (verify) referenceKinds.get(operation.reference)!.verify = verify;
            if (completed) operationRetirements.set(operation, completed);
            return operation;
        } catch (error) {
            throw translated(
                error,
                control && !control.submissionAttempted
                    ? "not-submitted"
                    : "uncertain",
                key,
            );
        }
    }
    incomingInvitations(
        options: BrowserSdkRequestOptions,
    ): BrowserIncomingInvitations {
        return incoming(this, options);
    }
}
export class BrowserParticipant {
    /** Which endpoint the server would choose for this participant now. */
    readonly route;
    constructor(
        private readonly client: BrowserSdkClient,
        readonly conversationId: ConversationId,
        readonly id: ParticipantId,
        readonly receiptSnapshot?: BrowserParticipantSnapshot,
        readonly receiptConversationRevision?: SdkRevision<"conversation">,
    ) {
        this.route = applicationParticipantRoute(
            client[applicationOf](),
            conversationId,
            id,
        );
        Object.freeze(this);
    }
    update(
        input: {
            readonly role: string;
            readonly expectedConversationRevision: SdkRevision<"conversation">;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserParticipant>> {
        fields(input, ["role", "expectedConversationRevision"], invalid);
        return this.client[submit](
            browserOperationKinds.conversation_participant_update,
            {
                participant_id: this.id,
                role: membershipRole(input.role, invalid),
            },
            {
                cid: this.conversationId,
                expected_revision: membershipRevision(
                    input.expectedConversationRevision,
                    invalid,
                ),
            },
            options,
        );
    }
    remove(
        input: {
            readonly expectedConversationRevision: SdkRevision<"conversation">;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserParticipant>> {
        fields(input, ["expectedConversationRevision"], invalid);
        return this.client[submit](
            browserOperationKinds.conversation_participant_remove,
            { participant_id: this.id },
            {
                cid: this.conversationId,
                expected_revision: membershipRevision(
                    input.expectedConversationRevision,
                    invalid,
                ),
            },
            options,
        );
    }
    async refresh(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserParticipantSnapshot> {
        const snapshot = await current(this.client).snapshot(
                this.conversationId,
                options,
            ),
            p = snapshot.conversation.participants.find(
                (p) => p.id === this.id,
            );
        if (!p) throw new BrowserSdkError("receipt-unavailable", "read-only");
        return p;
    }
}
export class BrowserConversation {
    readonly participants = {
        add: (
            input: {
                readonly identityId: IdentityId;
                readonly kind: BrowserIdentityKind;
                readonly role: string;
                readonly expectedRevision: SdkRevision<"conversation">;
            },
            options: BrowserSdkMutationOptions,
        ): Promise<BrowserOperation<BrowserParticipant>> => {
            fields(
                input,
                ["identityId", "kind", "role", "expectedRevision"],
                invalid,
            );
            if (!identifier(input.identityId) || !identityKind(input.kind))
                invalid();
            return this.client[submit](
                browserOperationKinds.conversation_participant_add,
                {
                    identity_id: input.identityId,
                    kind: input.kind,
                    role: membershipRole(input.role, invalid),
                },
                {
                    cid: this.id,
                    expected_revision: membershipRevision(
                        input.expectedRevision,
                        invalid,
                    ),
                },
                options,
            );
        },
        byId: (id: ParticipantId) => {
            sdkId(id);
            return new BrowserParticipant(this.client, this.id, id);
        },
        byIdentity: async (
            id: IdentityId,
            options: BrowserSdkRequestOptions,
        ) => {
            sdkId(id);
            const s = await this.refresh(options),
                p = s.participants.find((p) => p.identityId === id && p.active);
            if (!p)
                throw new BrowserSdkError("receipt-unavailable", "read-only");
            return new BrowserParticipant(this.client, this.id, p.id);
        },
    };
    readonly sessions = {
        byId: (id: SessionId) => {
            sdkId(id);
            return new BrowserSession(this.client, this.id, id);
        },
        invite: (
            input: {
                sessionId: SessionId;
                to: readonly ParticipantId[];
                medium: BrowserSessionMedium;
                intent: string;
                capabilities: Json;
            },
            options: BrowserSdkMutationOptions,
        ) => {
            fields(
                input,
                ["sessionId", "to", "medium", "intent", "capabilities"],
                invalid,
            );
            if (!identifier(input.sessionId)) invalid();
            const body = sessionInviteBody(input, invalid);
            return this.client[submit](
                browserOperationKinds.session_invite,
                body,
                { cid: this.id, sid: input.sessionId },
                options,
            );
        },
    };
    readonly files;
    readonly context;
    readonly calls;
    readonly phoneLegs;
    readonly providerStatus;
    readonly membership;
    readonly reportDelivered;
    readonly receiptPreferences;
    constructor(
        private readonly client: BrowserSdkClient,
        readonly id: ConversationId,
    ) {
        const named = applicationConversationFunctions(
            client[applicationOf](),
            id,
        );
        this.files = named.files;
        this.context = named.context;
        this.calls = named.calls;
        this.phoneLegs = named.phoneLegs;
        this.providerStatus = named.providerStatus;
        this.membership = named.membership;
        this.reportDelivered = named.reportDelivered;
        this.receiptPreferences = named.receiptPreferences;
        Object.freeze(this);
    }
    close(
        input: ConversationCloseOptions,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserConversation>> {
        const { expected_revision, ...body } = closeInput(input, invalid);
        return this.client[submit](
            browserOperationKinds.conversation_close,
            body,
            {
                cid: this.id,
                ...(expected_revision === undefined
                    ? {}
                    : { expected_revision: expected_revision as number }),
            },
            options,
        );
    }
    async history(
        query: MessageHistoryQuery,
        options: BrowserSdkRequestOptions,
    ): Promise<CanonicalHistoryPage> {
        const body = historyInput(query, invalid),
            state = current(this.client),
            bad = () => state.malformed();
        const frames = await state.request(
            "message.history",
            body,
            { cid: this.id },
            new Budget(options).options(),
        );
        const ack = verifyReplies(frames, this.id, undefined, bad);
        const messages = frames
            .slice(0, -1)
            .map((frame) =>
                frame.type === "message.send" ? frame.payload : bad(),
            );
        return freeze(
            historyPage(
                { messages, nextCursor: ack.next_cursor ?? null },
                body,
                bad,
            ),
        );
    }
    reportRead(
        messageId: MessageId,
        readAt: string,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<SdkReceiptAcknowledgement>> {
        return this.client[submit](
            browserOperationKinds.message_read,
            reportInput(messageId, readAt, invalid),
            { cid: this.id },
            options,
        );
    }
    send(
        input: {
            readonly messageId: MessageId;
            readonly to: BrowserNonEmpty<ParticipantId>;
            readonly text: string;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserMessageAcceptance>> {
        return this.client[submit](
            browserOperationKinds.message_send,
            messageBody(input, invalid),
            { cid: this.id },
            options,
        );
    }
    async receipts(
        messageId: MessageId,
        options: BrowserSdkRequestOptions,
    ): Promise<readonly BrowserDeliveryObservation[]> {
        const budget = new Budget(options),
            s = current(this.client),
            peer = s.peer,
            epoch = s.owner.status.physicalEpoch;
        try {
            return await s.applicationReads.receipts(
                this.id,
                messageId,
                { ...budget.options(), timeoutMs: budget.options().timeoutMs! },
                epoch,
                () => s.observe(peer, epoch),
            );
        } catch (error) {
            throw translated(error, "read-only");
        }
    }
    events(
        input: { readonly after?: BrowserCursor },
        options: BrowserSdkRequestOptions,
    ) {
        new Budget(options);
        const s = current(this.client),
            peer = s.peer,
            epoch = s.owner.status.physicalEpoch;
        return createBrowserEvents(this.id, input, options, {
            check: () => s.observe(peer, epoch),
            arm: () => s.eventLeases.arm(peer, this.id),
            read: (after, timeoutMs) =>
                s.owner.recoverConversation(
                    {
                        conversationId: this.id,
                        ...(after === undefined ? {} : { cursor: after }),
                        limit: 1,
                    },
                    { timeoutMs },
                ),
            reserve: (retire) => {
                s.observe(peer, epoch);
                if (s.eventReaders.size >= 8)
                    throw new BrowserSdkError("conflict", "read-only");
                s.eventReaders.add(retire);
                return () => s.eventReaders.delete(retire);
            },
            error: (kind) => new BrowserSdkError(kind, "read-only"),
            translated: (error) => translated(error, "read-only"),
            bad: () => s.malformed(),
        });
    }
    async refresh(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserConversationSnapshot> {
        return (await current(this.client).snapshot(this.id, options))
            .conversation;
    }
}
/** A record the server delivered inside its answer. */
export interface BrowserRecordingDelivery {
    readonly delivery: "inline";
    /** The record as the server sent it, for this reader's own projection. */
    readonly vcon: string;
    readonly contentHash: string;
}
export class BrowserSession {
    readonly connections = {
        /** Target-owned physical preparation for an existing endpoint move.
         * Start capture and render the returned Connection while completion is
         * pending. WebRTC completion requires decoded replacement audio/video.
         * The completion promise observes the original move, never a new offer
         * root. Existing candidate-Connection moves require separate adoption. */
        prepareReplacement: async (
            input: {
                operation: BrowserSdkOperationReference<BrowserMoveResult>;
                audio: StreamId;
                video?: { send: StreamId; receive: StreamId };
            },
            options: BrowserSdkRequestOptions,
        ): Promise<{
            readonly connection: BrowserConnection;
            readonly completion: Promise<BrowserCompletion<BrowserMoveResult>>;
        }> => {
            fields(input, ["operation", "audio", "video"], invalid);
            fields(options, ["timeoutMs", "signal"], invalid);
            const key = reference(
                referenceJson(input.operation),
                browserOperationKinds.connection_replace,
            );
            const context = key.continuation;
            if (
                key.scope.conversationId !== this.conversationId ||
                key.scope.sessionId !== this.id ||
                context?.kind !== "replacement" ||
                !identifier(input.audio)
            )
                invalid();
            if (context.target.kind !== "endpoint")
                throw new BrowserSdkError("unsupported", "not-submitted", key);
            const audio = input.audio,
                video = input.video ? { ...input.video } : undefined;
            if (video) {
                fields(video, ["send", "receive"], invalid);
                if (
                    ![video.send, video.receive].every(identifier) ||
                    new Set([audio, video.send, video.receive]).size !== 3
                )
                    invalid();
            }
            const budget = new Budget(options),
                s = current(this.client),
                peer = s.peer,
                epoch = s.owner.status.physicalEpoch;
            const operation = new BrowserOperation(
                this.client,
                key,
                browserOperationKinds.connection_replace,
            );
            let snapshot: BrowserOperationSnapshot;
            const moved = news(this.client, key);
            try {
                for (;;) {
                    s.observe(peer, epoch);
                    moved.follow();
                    snapshot = await operation.status(
                        budget.options() as BrowserSdkRequestOptions,
                    );
                    s.observe(peer, epoch);
                    if (
                        snapshot.state === "preparing" &&
                        snapshot.replacementPrepared === true
                    )
                        break;
                    if (!["accepted", "preparing"].includes(snapshot.state))
                        throw new BrowserSdkError("conflict", "not-submitted", key);
                    await budget.news(moved, key);
                }
            } finally {
                moved.close();
            }
            const connectionId = sdkId<"connection">(
                "replacement_" + snapshot.recordId!,
            );
            if (
                s.local.has(connectionId) ||
                s.pending.has(connectionId) ||
                s.local.size + s.pending.size >= 8
            )
                throw new BrowserSdkError("conflict", "not-submitted", key);
            const reservation = {};
            s.pending.set(connectionId, reservation);
            let begun:
                | {
                      prepared: Promise<
                          BrowserMediaConnection | BrowserRtcConnection
                      >;
                      completed: Promise<
                          import("./browser_replacement.js").BrowserReplacementReceipt
                      >;
                      readonly submissionAttempted: boolean;
                      owner?: BrowserRtcConnection;
                  }
                | undefined;
            try {
                const low = {
                    conversationId: this.conversationId,
                    sessionId: this.id,
                    connectionId,
                    operationId: key.operationId,
                    audio,
                    video: video?.send,
                    receiveVideo: video?.receive,
                    nativeVideoFeedback: s.nativeVideoFeedback,
                };
                const root = {
                    recordId: snapshot.recordId!,
                    operationId: key.operationId,
                    conversationId: this.conversationId,
                    sessionId: this.id,
                    sourceConnectionId: key.scope.connectionId!,
                    retainedConnectionId: context.retained_connection_id,
                    targetConnectionId: connectionId,
                    endpointId: context.target.id,
                    deviceId: peer.deviceId,
                };
                if (peer.controlTransport === "websocket") {
                    const currentSnapshot = await s.snapshot(
                        this.conversationId,
                        budget.options() as BrowserSdkRequestOptions,
                    );
                    s.observe(peer, epoch);
                    const participant =
                        currentSnapshot.conversation.participants.find(
                            (value) =>
                                value.identityId === s.actor && value.active,
                        );
                    const appearance = participant
                        ? currentSnapshot.appearances.get(
                              this.id + ":" + participant.id,
                          )
                        : undefined;
                    if (
                        !participant ||
                        !appearance ||
                        appearance.state !== "present" ||
                        appearance.membership_epoch !==
                            participant.membershipEpoch
                    )
                        throw new BrowserSdkError(
                            "application",
                            "not-submitted",
                            key,
                        );
                    const reservation = preparingReceiveReservations.get(snapshot);
                    let receiveReservation: OriginalWebRtcReceiveReservation | undefined;
                    if (reservation !== undefined) {
                        if (!low.video || !low.receiveVideo)
                            throw new BrowserSdkError("protocol", "not-submitted", key);
                        const owner = new WebRtcReceiveReservationIntentOwner({
                            recordId: root.recordId, operationId: root.operationId,
                            targetConnectionId: root.targetConnectionId,
                            audioStreamId: low.audio, previewStreamId: low.video,
                            publicStreamId: low.receiveVideo,
                        });
                        try {
                            const intent = owner.observe(reservation, root);
                            if (!intent) throw new BrowserSdkError("protocol", "not-submitted", key);
                            receiveReservation = Object.freeze({owner, intent});
                        } catch (error) { owner.close(); throw error; }
                    }
                    try {
                    begun = BrowserRtcConnection.beginReplacement(
                        peer,
                        low,
                        participant.id,
                        s.rtcConfiguration,
                        root,
                        budget.options(),
                        receiveReservation,
                    );
                    } catch (error) { receiveReservation?.owner.close(); throw error; }
                } else {
                    if (preparingReceiveReservations.has(snapshot))
                        throw new BrowserSdkError("protocol", "not-submitted", key);
                    begun = s
                        .nativePeer()
                        .beginReplacementConnection(
                            low,
                            root,
                            budget.options(),
                        );
                }
                const local = {
                    cid: this.conversationId,
                    sid: this.id,
                    epoch,
                    ready: begun.prepared,
                    rtc: begun.owner,
                    offerOperation: key.operationId,
                    generation: 0,
                    audio,
                    video: video?.send,
                };
                s.local.set(connectionId, local);
                s.cleanup.track(begun.prepared);
                s.cleanup.track(begun.completed);
                const completion = s.cleanup.track(
                    begun.completed
                        .then(async (receipt) => {
                            s.observe(peer, epoch);
                            if (s.local.get(connectionId) !== local)
                                throw new BrowserSdkError(
                                    "cancelled",
                                    "read-only",
                                    key,
                                );
                            local.generation = receipt.generation;
                            const result = await operation.wait(
                                budget.options() as BrowserSdkRequestOptions,
                            );
                            s.observe(peer, epoch);
                            return result;
                        })
                        .catch((error) => {
                            if (
                                s.local.get(connectionId) === local &&
                                !local.rtc?.replacementMayHaveCommitted &&
                                !s.mediaPeer?.replacementMayHaveCommitted(
                                    connectionId,
                                )
                            ) {
                                if (local.rtc) {
                                    local.rtc.close();
                                    s.cleanup.track(local.rtc.shutdown(), true);
                                } else
                                    s.mediaPeer?.retireLocalConnection(
                                        connectionId,
                                    );
                                s.local.delete(connectionId);
                            }
                            throw translated(error, "uncertain", key);
                        }),
                );
                void completion.catch(() => {});
                const prepared = await begun.prepared;
                prepared.onClose(() => {
                    if (local.rtc) s.cleanup.track(local.rtc.shutdown(), true);
                    if (s.local.get(connectionId) === local)
                        s.local.delete(connectionId);
                });
                s.observe(peer, epoch);
                budget.options();
                return Object.freeze({
                    connection: new BrowserConnection(
                        this.client,
                        this.conversationId,
                        this.id,
                        connectionId,
                    ),
                    completion,
                });
            } catch (error) {
                throw translated(
                    error,
                    begun?.submissionAttempted ? "uncertain" : "not-submitted",
                    key,
                );
            } finally {
                if (s.pending.get(connectionId) === reservation)
                    s.pending.delete(connectionId);
            }
        },
        byId: (id: ConnectionId) => {
            sdkId(id);
            return new BrowserConnection(
                this.client,
                this.conversationId,
                this.id,
                id,
            );
        },
        offer: async (
            input: {
                connectionId: ConnectionId;
                streams: BrowserNonEmpty<BrowserOfferedStream>;
                purpose?: "handoff-preparation";
            },
            options: BrowserSdkMutationOptions,
        ): Promise<BrowserOperation<BrowserConnection>> => {
            if (
                !input ||
                !identifier(input.connectionId) ||
                !options ||
                !identifier(options.operationId)
            )
                invalid();
            fields(input, ["connectionId", "streams", "purpose"], invalid);
            return this.beginOffer(input, options);
        },
        /** Join the private consultation that names you, with a device of your
         * own. The record of the agent's `session.consult` is a name, not a
         * permission. The device stays muted until the server switches the
         * call; the completed operation proves only that it is ready. A failed
         * answer ends the consultation, and the agent asks again. */
        answerConsultation: async (
            input: {
                connectionId: ConnectionId;
                consultationRecordId: BrowserOperationRecordId;
                audio: BrowserOfferedStream;
            },
            options: BrowserSdkMutationOptions,
        ): Promise<BrowserOperation<BrowserConnection>> => {
            if (
                !input ||
                !identifier(input.connectionId) ||
                !identifier(input.consultationRecordId) ||
                !options ||
                !identifier(options.operationId) ||
                input.audio?.kind !== "audio" ||
                input.audio.direction !== "sendrecv"
            )
                invalid();
            fields(
                input,
                ["connectionId", "consultationRecordId", "audio"],
                invalid,
            );
            return this.beginOffer(
                {
                    connectionId: input.connectionId,
                    streams: { first: input.audio, rest: [] },
                },
                options,
                input.consultationRecordId,
            );
        },
    };

    private async beginOffer(
        input: {
            connectionId: ConnectionId;
            streams: BrowserNonEmpty<BrowserOfferedStream>;
            purpose?: "handoff-preparation";
        },
        options: BrowserSdkMutationOptions,
        consultation?: BrowserOperationRecordId,
    ): Promise<BrowserOperation<BrowserConnection>> {
        const streams = offeredStreams(input.streams, invalid);
        if (
            input.purpose !== undefined &&
            (input.purpose !== "handoff-preparation" ||
                streams.length !== 1 ||
                streams[0].kind !== "audio" ||
                streams[0].direction !== "sendrecv")
        )
            invalid();
        const low: BrowserConnectionOptions = {
            conversationId: this.conversationId,
            sessionId: this.id,
            connectionId: input.connectionId,
            operationId: options.operationId,
            purpose: input.purpose,
            consultation,
        };
        const seen = new Set<string>();
        for (const stream of streams) {
            if (
                !stream ||
                !identifier(stream.id) ||
                !["audio", "video", "screen", "data"].includes(stream.kind) ||
                !["sendrecv", "sendonly", "recvonly", "inactive"].includes(
                    stream.direction,
                ) ||
                !Array.isArray(stream.codecs) ||
                !stream.codecs.length
            )
                invalid();
            // The installed native browser backend currently owns these exact
            // fixed codecs/directions. Unsupported choices never downgrade.
            if (
                stream.direction !== "sendrecv" ||
                stream.codecs.length !== 1 ||
                (stream.kind === "audio"
                    ? stream.codecs[0] !== "opus"
                    : stream.kind === "data"
                      ? !["text", "json", "binary"].includes(stream.codecs[0])
                      : stream.codecs[0] !== "vp8") ||
                (stream.kind !== "data" && seen.has(stream.kind))
            )
                throw new BrowserSdkError("unsupported", "not-submitted");
            seen.add(stream.kind);
            if (stream.kind === "data")
                (low.data ??= []).push({
                    id: stream.id,
                    protocol: stream.codecs[0] as "text" | "json" | "binary",
                });
            else low[stream.kind as "audio" | "video" | "screen"] = stream.id;
        }
        const connectionId = low.connectionId;
        const budget = new Budget(options),
            s = current(this.client),
            peer = s.peer,
            epoch = s.owner.status.physicalEpoch;
        const key = reference(
            referenceJson({
                operationId: options.operationId,
                command: "connection.offer",
                scope: {
                    conversationId: this.conversationId,
                    sessionId: this.id,
                    connectionId: input.connectionId,
                },
            }),
            browserOperationKinds.connection_offer,
        );
        if (
            s.local.has(connectionId) ||
            s.pending.has(connectionId) ||
            s.local.size + s.pending.size >= 8
        )
            throw new BrowserSdkError("conflict", "not-submitted", key);
        const reservation = {};
        s.pending.set(connectionId, reservation);
        let begun:
            | {
                  accepted: Promise<void>;
                  ready: Promise<BrowserMediaConnection | BrowserRtcConnection>;
                  readonly submissionAttempted: boolean;
                  owner?: BrowserRtcConnection;
              }
            | undefined;
        try {
            if (peer.controlTransport === "websocket") {
                if (
                    !low.audio ||
                    low.consultation ||
                    low.data?.length ||
                    (low.screen && low.video)
                )
                    throw new BrowserSdkError(
                        "unsupported",
                        "not-submitted",
                        key,
                    );
                const snapshot = await s.snapshot(
                    this.conversationId,
                    budget.options() as BrowserSdkRequestOptions,
                );
                s.observe(peer, epoch);
                const participant = snapshot.conversation.participants.find(
                    (v) => v.identityId === s.actor && v.active,
                );
                const presence = participant
                    ? snapshot.appearances.get(this.id + ":" + participant.id)
                    : undefined;
                if (
                    !participant ||
                    !presence ||
                    presence.state !== "present" ||
                    presence.membership_epoch !== participant.membershipEpoch
                )
                    throw new BrowserSdkError(
                        "application",
                        "not-submitted",
                        key,
                    );
                begun = BrowserRtcConnection.begin(
                    peer,
                    low,
                    participant.id,
                    s.rtcConfiguration,
                    budget.options(),
                );
            } else
                begun = s.nativePeer().beginOfferConnection(
                    {
                        ...low,
                        nativeVideoFeedback: s.nativeVideoFeedback,
                    },
                    budget.options(),
                );
            const local = {
                cid: this.conversationId,
                sid: this.id,
                epoch,
                ready: begun.ready,
                rtc: begun.owner,
                offerOperation: key.operationId,
                generation: 1,
                audio: low.audio,
                video: low.video,
                screen: low.screen,
            };
            s.local.set(connectionId, local);
            s.cleanup.track(begun.ready);
            s.cleanup.track(begun.accepted);
            const rtc = begun.owner;
            rtc?.onClose(() => {
                // The Connection may end before Client.close. Keep its
                // asynchronous cleanup owned after removing the live handle.
                s.cleanup.track(rtc.shutdown(), true);
                if (s.local.get(connectionId) === local)
                    s.local.delete(connectionId);
            });
            void begun.ready.catch(() => {
                if (s.local.get(connectionId) === local)
                    s.local.delete(connectionId);
            });
            await begun.accepted;
            s.observe(peer, epoch);
            budget.options();
            return new BrowserOperation(
                this.client,
                key,
                browserOperationKinds.connection_offer,
            );
        } catch (error) {
            throw translated(
                error,
                begun?.submissionAttempted ? "uncertain" : "not-submitted",
                key,
            );
        } finally {
            if (s.pending.get(connectionId) === reservation)
                s.pending.delete(connectionId);
        }
    }

    /** One page of the Session's observations over application HTTP. */
    readonly observations;
    constructor(
        private readonly client: BrowserSdkClient,
        readonly conversationId: ConversationId,
        readonly id: SessionId,
        readonly receiptSnapshot?: BrowserSessionSnapshot,
        readonly receiptConsultationReturn?: BrowserConsultationReturnReceipt,
        private readonly codecWork?: BrowserOperation<SdkCodecReconciliationOutcome>,
    ) {
        this.observations = applicationSessionObservations(
            client[applicationOf](),
            conversationId,
            id,
        );
        Object.freeze(this);
    }
    readonly recordings = Object.freeze({
        /** One signed `recording.vcon-fetch` for this Session. Answers the
         * record when the server delivers it in the answer. A delivery by
         * reference is refused as `unsupported`: the server's record address
         * admits no sign-in of a page, so nothing is fetched from it here. */
        fetch: async (
            selector: {
                readonly uuid?: string;
                readonly url?: string;
                readonly contentHash?: string;
            },
            options: BrowserSdkRequestOptions,
        ): Promise<BrowserRecordingDelivery> => {
            fields(selector, ["uuid", "url", "contentHash"], invalid);
            const text = (v: unknown, max: number) =>
                v === undefined ||
                (typeof v === "string" &&
                    v.length > 0 &&
                    v.length <= max &&
                    !/[\s\p{Cc}]/u.test(v));
            if (
                (selector.uuid === undefined && selector.url === undefined) ||
                !(
                    selector.uuid === undefined ||
                    /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/.test(
                        String(selector.uuid),
                    )
                ) ||
                !text(selector.url, 2048) ||
                !text(selector.contentHash, 512)
            )
                invalid();
            const state = current(this.client),
                bad = () => state.malformed();
            const frames = await state.request(
                "recording.vcon-fetch",
                {
                    ...(selector.uuid === undefined
                        ? {}
                        : { uuid: selector.uuid }),
                    ...(selector.url === undefined ? {} : { url: selector.url }),
                    ...(selector.contentHash === undefined
                        ? {}
                        : { content_hash: selector.contentHash }),
                },
                { cid: this.conversationId, sid: this.id },
                new Budget(options).options(),
            );
            const [reply, ack] = frames;
            if (
                frames.length !== 2 ||
                ack.type !== "ack" ||
                reply.type !== "recording.vcon-fetched" ||
                frames.some(
                    (f) => f.cid !== this.conversationId || f.sid !== this.id,
                )
            )
                return bad();
            const p = reply.payload;
            if (
                typeof p.content_hash !== "string" ||
                !p.content_hash ||
                p.content_hash.length > 512 ||
                (selector.contentHash !== undefined &&
                    p.content_hash !== selector.contentHash)
            )
                return bad();
            if (p.delivery === "url") {
                if (typeof p.url !== "string" || !p.url || p.vcon != null)
                    return bad();
                throw new BrowserSdkError("unsupported", "read-only");
            }
            if (
                p.delivery !== "inline" ||
                typeof p.vcon !== "string" ||
                !p.vcon ||
                p.url != null ||
                p.expires_at != null
            )
                return bad();
            return Object.freeze({
                delivery: "inline",
                vcon: p.vcon,
                contentHash: p.content_hash,
            });
        },
    });
    codecReconciliation(): BrowserOperation<SdkCodecReconciliationOutcome> | undefined {
        return this.codecWork;
    }
    async refresh(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserSessionSnapshot> {
        const snapshot = await current(this.client).snapshot(
                this.conversationId,
                options,
            ),
            s = snapshot.sessions.get(this.id);
        if (!s) throw new BrowserSdkError("receipt-unavailable", "read-only");
        return s;
    }
    async handoff(
        input: BrowserHandoffInput,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserHandoffResult>> {
        fields(options, ["timeoutMs", "signal", "operationId"], invalid);
        const key: BrowserOperationReference = freeze({
            operationId: options.operationId,
            command: "session.handoff",
            scope: {
                conversationId: this.conversationId,
                sessionId: this.id,
                ...(identifier(input?.via) ? { connectionId: input.via } : {}),
            },
        });
        const bad = () => {
            throw new BrowserSdkError("validation", "not-submitted", key);
        };
        let intent: ReturnType<typeof handoffIntent>, budget: Budget;
        try {
            if (!identifier(key.operationId)) bad();
            intent = handoffIntent(input, bad);
            budget = new Budget(options);
            if (input.consultation !== undefined) {
                if (!(input.consultation instanceof BrowserOperation)) bad();
                const parent = this.client.operations.recover(
                        input.consultation.reference,
                    ),
                    saved = parent.reference;
                if (
                    saved.scope.conversationId !== this.conversationId ||
                    saved.scope.sessionId !== this.id ||
                    saved.operationId === key.operationId ||
                    saved.continuation?.kind !== "consultation" ||
                    saved.continuation.retained_connection_id !==
                        intent.context.retained_connection_id
                )
                    bad();
                const record =
                    saved.continuation!.kind === "consultation"
                        ? (saved.continuation!.record_id ??
                          (
                              await parent.status(
                                  budget.options() as BrowserSdkRequestOptions,
                              )
                          ).recordId)
                        : undefined;
                if (!identifier(record))
                    throw new BrowserSdkError(
                        "receipt-unavailable",
                        "not-submitted",
                        key,
                    );
                intent.body.consultation_record_id = record;
            }
            budget.options();
        } catch (error) {
            const failure = translated(error, "not-submitted");
            throw new BrowserSdkError(
                failure.kind,
                "not-submitted",
                key,
                failure.problem,
            );
        }
        const scope = {
            cid: this.conversationId,
            sid: this.id,
            connid: intent!.via,
            expected_revision: intent!.expected,
        };
        return this.client[submit](
            browserOperationKinds.session_handoff,
            intent!.body,
            scope,
            mutationRemainder(budget!, key),
            scope,
            intent!.context,
        );
    }
    consult(
        input: BrowserConsultInput,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserConsultationResult>> {
        fields(options, ["timeoutMs", "signal", "operationId"], invalid);
        const body = consultBody(input, invalid),
            scope = {
                cid: this.conversationId,
                sid: this.id,
                connid: input.via,
                expected_revision: input.expectedTopologyRevision,
            };
        return this.client[submit](
            browserOperationKinds.session_consult,
            body,
            scope,
            options,
            scope,
            { kind: "consultation", retained_connection_id: input.retain },
        );
    }
    inviteParticipants(
        input: {
            readonly to: BrowserNonEmpty<ParticipantId>;
            readonly medium: BrowserSessionMedium;
            readonly intent: string;
            readonly capabilities: Json;
            readonly expectedTopologyRevision: SdkRevision<"topology">;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserSession>> {
        fields(
            input,
            [
                "to",
                "medium",
                "intent",
                "capabilities",
                "expectedTopologyRevision",
            ],
            invalid,
        );
        const body = sessionInviteBody(
            { ...input, to: nonEmpty(input.to, identifier, 256, invalid) },
            invalid,
        );
        return this.client[submit](
            browserOperationKinds.session_invite,
            body,
            {
                cid: this.conversationId,
                sid: this.id,
                expected_revision: sdkRevision(input.expectedTopologyRevision),
            },
            options,
        );
    }
    update(
        input: BrowserSessionUpdate,
        expectedTopologyRevision: SdkRevision<"topology">,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserSession>> {
        return this.client[submit](
            browserOperationKinds.session_update,
            sessionUpdateBody(input, invalid),
            {
                cid: this.conversationId,
                sid: this.id,
                expected_revision: sdkRevision(expectedTopologyRevision),
            },
            options,
        );
    }
    accept(
        input: {
            capabilities: Json;
            expectedTopologyRevision: SdkRevision<"topology">;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserSession>> {
        fields(input, ["capabilities", "expectedTopologyRevision"], invalid);
        sessionCapabilities(input.capabilities, invalid);
        return this.client[submit](
            browserOperationKinds.session_accept,
            { capabilities_answer: input.capabilities },
            {
                cid: this.conversationId,
                sid: this.id,
                expected_revision: sdkRevision(input.expectedTopologyRevision),
            },
            options,
        );
    }
    private decide<T>(
        k: BrowserOperationKind<T>,
        input: {
            reasonCode: number;
            reason: string;
            expectedTopologyRevision: SdkRevision<"topology">;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<T>> {
        if (
            !input ||
            !Number.isInteger(input.reasonCode) ||
            input.reasonCode < 0 ||
            input.reasonCode > 65535 ||
            !boundedText(input.reason, 256, true)
        )
            invalid();
        return this.client[submit](
            k,
            { reason_code: input.reasonCode, reason: input.reason },
            {
                cid: this.conversationId,
                sid: this.id,
                expected_revision: sdkRevision(input.expectedTopologyRevision),
            },
            options,
        );
    }
    reject(
        input: {
            reasonCode: number;
            reason: string;
            expectedTopologyRevision: SdkRevision<"topology">;
        },
        options: BrowserSdkMutationOptions,
    ) {
        return this.decide(browserOperationKinds.session_reject, input, options);
    }
    cancelInvitation(
        input: {
            reasonCode: number;
            reason: string;
            expectedTopologyRevision: SdkRevision<"topology">;
        },
        options: BrowserSdkMutationOptions,
    ) {
        return this.decide(
            browserOperationKinds.session_cancel,
            input,
            options,
        );
    }
    end(
        input: {
            reasonCode: number;
            reason: string;
            expectedTopologyRevision: SdkRevision<"topology">;
        },
        options: BrowserSdkMutationOptions,
    ) {
        return this.decide(browserOperationKinds.session_end, input, options);
    }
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
function incoming(
    client: BrowserSdkClient,
    options: BrowserSdkRequestOptions,
): BrowserIncomingInvitations {
    new Budget(options);
    const s = current(client);
    if (s.reader) throw new BrowserSdkError("conflict", "read-only");
    s.reader = true;
    const captured = { timeoutMs: options.timeoutMs, signal: options.signal },
        stop = new AbortController();
    let closed = false,
        busy = false;
    const reader: BrowserIncomingInvitations = {
        [Symbol.asyncIterator]() {
            return reader;
        },
        async next() {
            if (closed) return { done: true, value: undefined };
            if (busy) throw new BrowserSdkError("conflict", "read-only");
            const combined = AbortSignal.any([
                    stop.signal,
                    ...(captured.signal ? [captured.signal] : []),
                ]),
                budget = new Budget({ ...captured, signal: combined });
            busy = true;
            try {
                for (;;) {
                    budget.options();
                    if (s.invitationFailure) throw s.invitationFailure;
                    const peer = s.peer,
                        epoch = s.owner.status.physicalEpoch;
                    const queued = s.inbox.peek();
                    if (!queued) {
                        await new Promise<void>((resolve, reject) => {
                            let timer: ReturnType<typeof setTimeout>;
                            const finish = () => {
                                    clearTimeout(timer);
                                    combined.removeEventListener(
                                        "abort",
                                        cancel,
                                    );
                                    if (s.wake === finish) s.wake = undefined;
                                    resolve();
                                },
                                cancel = () => {
                                    clearTimeout(timer);
                                    combined.removeEventListener(
                                        "abort",
                                        cancel,
                                    );
                                    if (s.wake === finish) s.wake = undefined;
                                    reject(
                                        new BrowserSdkError(
                                            "cancelled",
                                            "read-only",
                                        ),
                                    );
                                };
                            s.wake = finish;
                            timer = setTimeout(
                                finish,
                                budget.options().timeoutMs,
                            );
                            combined.addEventListener("abort", cancel, {
                                once: true,
                            });
                            if (combined.aborted) cancel();
                        });
                        continue;
                    }
                    if (queued.epoch !== epoch) {
                        s.inbox.consume(queued);
                        continue;
                    }
                    const f = queued.frame,
                        p = f.payload;
                    const to = (p.to as string[])[0];
                    // A local wait can detach without cancelling the physical's
                    // finite read. A later wait drains that original work, then
                    // performs its own fresh authorized read; no cached delivery.
                    const previous = s.invitationRead;
                    if (previous) {
                        await boundedLocal(
                            previous.then(
                                () => {},
                                () => {},
                            ),
                            budget.options() as BrowserSdkRequestOptions,
                        );
                        s.observe(peer, epoch);
                        if (s.invitationFailure) throw s.invitationFailure;
                        if (s.inbox.peek() !== queued) continue;
                    }
                    const work = s.snapshot(
                        f.cid as ConversationId, { timeoutMs: 2000 }, "invitation",
                    );
                    s.invitationRead = work;
                    const release = () => {
                        if (s.invitationRead === work)
                            s.invitationRead = undefined;
                    };
                    void work.then(release, release);
                    const snapshot = await boundedLocal(
                        work,
                        budget.options() as BrowserSdkRequestOptions,
                    );
                    s.observe(peer, epoch);
                    budget.options();
                    if (s.invitationFailure) throw s.invitationFailure;
                    if (!s.inbox.consume(queued)) continue;
                    const target = snapshot.conversation.participants.find(
                            (v) =>
                                v.id === to &&
                                v.identityId === s.actor &&
                                v.active,
                        ),
                        view = snapshot.sessions.get(f.sid as string),
                        appearance = snapshot.appearances.get(f.sid + ":" + to);
                    if (
                        snapshot.conversation.closed ||
                        !target ||
                        !view ||
                        ["ended", "rejected", "cancelled", "failed"].includes(
                            view.state,
                        ) ||
                        !appearance ||
                        appearance.membership_epoch !==
                            target.membershipEpoch ||
                        appearance.state !== "invited"
                    )
                        continue;
                    return {
                        done: false,
                        value: freeze({
                            session: new BrowserSession(
                                client,
                                f.cid as ConversationId,
                                f.sid as SessionId,
                            ),
                            from: p.from as ParticipantId,
                            to: to as ParticipantId,
                            operationId: f.operation_id as OperationId,
                            source: {
                                kind: "session.invite" as const,
                                correlationId: f.operation_id as OperationId,
                            },
                            medium: p.medium as BrowserSessionMedium,
                            intent: p.intent as string,
                            capabilities: copy(p.capabilities_offer),
                        }),
                    };
                }
            } catch (e) {
                if (closed) return { done: true, value: undefined };
                throw translated(e, "read-only");
            } finally {
                busy = false;
            }
        },
        async close() {
            if (closed) return;
            closed = true;
            s.reader = false;
            stop.abort();
            s.wake?.();
        },
        async return() {
            await reader.close();
            return { done: true, value: undefined };
        },
    };
    return reader;
}

/** Local graph/canvas sources remain caller-owned. Each capture owns its derived
 * tracks and graph edges. An optional owned stream supplies only kinds not
 * selected by audioNode/videoCanvas. Device IDs and media objects stay local. */
export type BrowserCaptureInput = {
    audio?: boolean;
    stream?: MediaStream;
    state?: BrowserMediaCaptureOptions["state"];
} & (
    | {
          videoCanvas?: undefined;
          videoElement?: undefined;
          video?: "camera" | "screen";
          videoDeviceId?: string;
      }
    | {
          /** Borrow a fixed-size 1–640 × 1–360 canvas; supplied streams may contain only audio. */
          videoCanvas: HTMLCanvasElement;
          videoElement?: never;
          video: "camera";
          videoDeviceId?: never;
      }
    | {
          /** Borrow a native presentation within the video profile. */
          videoElement: HTMLVideoElement;
          videoCanvas?: never;
          video: "camera";
          videoDeviceId?: never;
      }
) &
    (
        | { audioNode?: undefined; audioDeviceId?: string }
        | {
              audio: true;
              audioNode: AudioNode;
              audioDeviceId?: never;
          }
    );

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
function connectionView(
    d: JsonObject,
    cid: ConversationId,
    bad: () => never,
): BrowserConnectionSnapshot {
    if (
        !identifier(d.connection_id) ||
        !identifier(d.session_id) ||
        !identifier(d.participant_id) ||
        !identifier(d.endpoint_id) ||
        !identifier(d.device_id) ||
        !numeric(d.membership_epoch) ||
        d.membership_epoch < 1 ||
        !numeric(d.generation) ||
        d.generation < 1 ||
        !numeric(d.revision) ||
        !(
            d.stream_revision === null ||
            (numeric(d.stream_revision) && d.stream_revision > 0)
        ) ||
        !boundedText(d.state, 64) ||
        !(d.replaces === null || identifier(d.replaces))
    )
        return bad();
    return freeze({
        id: d.connection_id as ConnectionId,
        conversationId: cid,
        sessionId: d.session_id as SessionId,
        participantId: d.participant_id as ParticipantId,
        generation: d.generation,
        resourceRevision: d.revision as SdkRevision<"connection-resource">,
        ...(d.stream_revision === null
            ? {}
            : { streamRevision: d.stream_revision as SdkRevision<"stream"> }),
        state: d.state,
    });
}
function streamView(
    d: JsonObject,
    cid: ConversationId,
    bad: () => never,
): BrowserStreamSnapshot {
    if (
        !identifier(d.stream_id) ||
        !identifier(d.session_id) ||
        !identifier(d.participant_id) ||
        !(d.connection_id === null || identifier(d.connection_id)) ||
        !["audio", "video", "screen", "data"].includes(String(d.medium)) ||
        !boundedText(d.state, 64) ||
        !numeric(d.revision)
    )
        return bad();
    return freeze({
        id: d.stream_id as StreamId,
        conversationId: cid,
        sessionId: d.session_id as SessionId,
        connectionId: d.connection_id as ConnectionId | null,
        participantId: d.participant_id as ParticipantId,
        medium: d.medium as BrowserStreamSnapshot["medium"],
        state: d.state,
        resourceRevision: d.revision as SdkRevision<"stream-resource">,
        ownership: "observation" as const,
    });
}
async function boundedLocal<T>(
    work: Promise<T>,
    options: BrowserSdkRequestOptions,
): Promise<T> {
    // A pre-aborted wait still leaves owned retirement running.
    void work.catch(() => {});
    const budget = new Budget(options);
    return new Promise<T>((resolve, reject) => {
        let settled = false;
        const finish = (error: unknown, value?: T) => {
            if (settled) return;
            settled = true;
            clearTimeout(timer);
            options.signal?.removeEventListener("abort", abort);
            error ? reject(error) : resolve(value!);
        };
        const abort = () =>
            finish(new BrowserSdkError("cancelled", "read-only"));
        const timer = setTimeout(
            () => finish(new BrowserSdkError("deadline", "read-only")),
            budget.options().timeoutMs,
        );
        options.signal?.addEventListener("abort", abort, { once: true });
        if (options.signal?.aborted) abort();
        work.then(
            (value) => finish(undefined, value),
            (error) => finish(translated(error, "read-only")),
        );
    });
}
export class BrowserConnection {
    /** Restart only this physical's original WebRTC peer. The operation ID,
     * complete offer and pending application stay with that owner on timeout.
     * Completion records server-observed ICE; decoded media remains separate. */
    async restartIce(
        expectedStreamRevision: SdkRevision<"stream">,
        expectedIceGeneration: number,
        options: BrowserSdkMutationOptions,
    ) {
        fields(options, ["timeoutMs", "signal", "operationId"], invalid);
        const revision = sdkRevision(expectedStreamRevision);
        const key = {
            operationId: options.operationId,
            command: "connection.update",
            scope: {
                conversationId: this.conversationId,
                sessionId: this.sessionId,
                connectionId: this.id,
            },
        };
        let rtc: BrowserRtcConnection | undefined;
        let recorded = false;
        try {
            const { native, local, s, peer, epoch } =
                await this.native(options);
            if (!(native instanceof BrowserRtcConnection))
                throw new BrowserSdkError("unsupported", "not-submitted", key);
            rtc = native;
            const receipt = await rtc.restartIce(
                options.operationId,
                revision,
                expectedIceGeneration,
                options,
            );
            recorded = true;
            s.observe(peer, epoch);
            if (
                s.local.get(this.id) !== local ||
                receipt.connectionGeneration !== local.generation
            )
                throw new BrowserSdkError(
                    "receipt-unavailable",
                    "recorded",
                    key,
                );
            return receipt;
        } catch (error) {
            throw translated(
                error,
                recorded
                    ? "recorded"
                    : error instanceof ConnectError &&
                        error.code === "operation-failed"
                      ? "refused"
                      : rtc?.savedIceRestart?.submissionAttempted
                        ? "uncertain"
                        : "not-submitted",
                key,
            );
        }
    }
    readonly streams = {
        subscribe: (
            input: {
                readonly selectors: BrowserNonEmpty<BrowserStreamSelector>;
                readonly expectedStreamRevision: SdkRevision<"stream">;
            },
            options: BrowserSdkMutationOptions,
        ): Promise<BrowserOperation<BrowserStreamSelectionReceipt>> => {
            if (!input) invalid();
            return this.client[submit](
                browserOperationKinds.stream_subscribe,
                subscribeBody(input.selectors, invalid),
                {
                    cid: this.conversationId,
                    sid: this.sessionId,
                    connid: this.id,
                    expected_revision: sdkRevision(
                        input.expectedStreamRevision,
                    ),
                },
                options,
            );
        },
        unsubscribe: (
            input: {
                readonly streams: BrowserNonEmpty<StreamId>;
                readonly expectedStreamRevision: SdkRevision<"stream">;
            },
            options: BrowserSdkMutationOptions,
        ): Promise<BrowserOperation<BrowserStreamSelectionReceipt>> => {
            if (!input) invalid();
            return this.client[submit](
                browserOperationKinds.stream_unsubscribe,
                unsubscribeBody(input.streams, invalid),
                {
                    cid: this.conversationId,
                    sid: this.sessionId,
                    connid: this.id,
                    expected_revision: sdkRevision(
                        input.expectedStreamRevision,
                    ),
                },
                options,
            );
        },
        byId: (id: StreamId) => {
            sdkId(id);
            return new BrowserStream(
                this.client,
                this.conversationId,
                this.sessionId,
                this.id,
                id,
            );
        },
        list: async (
            options: BrowserSdkRequestOptions,
        ): Promise<readonly BrowserStream[]> => {
            const snapshot = await current(this.client).snapshot(
                this.conversationId,
                options,
            );
            const connection = snapshot.connections.get(this.id);
            if (!connection || connection.sessionId !== this.sessionId)
                throw new BrowserSdkError("receipt-unavailable", "read-only");
            return Object.freeze(
                [...snapshot.streams.values()]
                    .filter(
                        (v) =>
                            v.connectionId === this.id &&
                            v.sessionId === this.sessionId,
                    )
                    .map((v) => this.streams.byId(v.id)),
            );
        },
    };
    constructor(
        private readonly client: BrowserSdkClient,
        readonly conversationId: ConversationId,
        readonly sessionId: SessionId,
        readonly id: ConnectionId,
        readonly receiptStreamRevision?: SdkRevision<"stream">,
    ) {
        Object.freeze(this);
    }
    async refresh(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserConnectionSnapshot> {
        const c = (
            await current(this.client).snapshot(this.conversationId, options)
        ).connections.get(this.id);
        if (!c || c.sessionId !== this.sessionId)
            throw new BrowserSdkError("receipt-unavailable", "read-only");
        const s = current(this.client),
            local = s.local.get(this.id);
        if (
            local &&
            local.cid === this.conversationId &&
            local.sid === this.sessionId &&
            local.epoch === s.owner.status.physicalEpoch &&
            local.generation === c.generation
        ) {
            let revision = Math.max(c.streamRevision ?? 0, local.revision ?? 0);
            if (s.mediaPeer)
                try {
                    revision = Math.max(
                        revision,
                        s.mediaPeer.revision(this.id),
                    );
                } catch {
                    /* Retired or not installed locally. */
                }
            if (revision > 0)
                return freeze({
                    ...c,
                    streamRevision: revision as SdkRevision<"stream">,
                });
        }
        return c;
    }
    update(
        input: BrowserConnectionUpdate,
        expectedStreamRevision: SdkRevision<"stream">,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserConnectionUpdateReceipt>> {
        return this.client[submit](
            browserOperationKinds.connection_update,
            updateBody(input, invalid),
            {
                cid: this.conversationId,
                sid: this.sessionId,
                connid: this.id,
                expected_revision: sdkRevision(expectedStreamRevision),
            },
            options,
        );
    }
    replaceDevice(
        input: BrowserMoveInput,
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserMoveResult>> {
        fields(options, ["timeoutMs", "signal", "operationId"], invalid);
        const intent = moveIntent(input, this.id, invalid),
            scope = {
                cid: this.conversationId,
                sid: this.sessionId,
                connid: this.id,
                expected_revision: intent.expected,
            };
        return this.client[submit](
            browserOperationKinds.connection_replace,
            intent.body,
            scope,
            options,
            scope,
            intent.context,
        );
    }
    end(
        input: {
            reasonCode: number;
            reason: string;
            expectedStreamRevision?: SdkRevision<"stream">;
        },
        options: BrowserSdkMutationOptions,
    ): Promise<BrowserOperation<BrowserConnection>> {
        if (
            !input ||
            !Number.isInteger(input.reasonCode) ||
            input.reasonCode < 0 ||
            input.reasonCode > 65535 ||
            !boundedText(input.reason, 256, true)
        )
            invalid();
        return this.client[submit](
            browserOperationKinds.connection_end,
            { reason_code: input.reasonCode, reason: input.reason },
            {
                cid: this.conversationId,
                sid: this.sessionId,
                connid: this.id,
                ...(input.expectedStreamRevision === undefined
                    ? {}
                    : {
                          expected_revision: sdkRevision(
                              input.expectedStreamRevision,
                          ),
                      }),
            },
            options,
        );
    }
    private async native(options: BrowserSdkRequestOptions) {
        const s = current(this.client),
            peer = s.peer,
            epoch = s.owner.status.physicalEpoch,
            local = s.local.get(this.id);
        if (
            !local ||
            local.cid !== this.conversationId ||
            local.sid !== this.sessionId ||
            local.epoch !== epoch
        )
            throw new BrowserSdkError("receipt-unavailable", "read-only");
        const budget = new Budget(options);
        const native = await boundedLocal(
            local.ready,
            budget.options() as BrowserSdkRequestOptions,
        );
        while (local.control)
            await boundedLocal(
                local.control,
                budget.options() as BrowserSdkRequestOptions,
            );
        s.observe(peer, epoch);
        if (s.local.get(this.id) !== local)
            throw new BrowserSdkError("receipt-unavailable", "read-only");
        return { native, local, s, peer, epoch };
    }
    /** Local capture is explicit and owns only this physical's negotiated senders. */
    async capture(
        input: BrowserCaptureInput,
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserCaptureHandle> {
        if (
            !input ||
            (input.audio !== undefined && typeof input.audio !== "boolean") ||
            (input.video !== undefined &&
                !["camera", "screen"].includes(input.video)) ||
            (!input.audio && !input.video)
        )
            invalid();
        const captured = { ...input },
            budget = new Budget(options),
            { native, local, s, peer, epoch } = await this.native(
                budget.options() as BrowserSdkRequestOptions,
            );
        const audio = captured.audio ? local.audio : undefined,
            video =
                captured.video === undefined
                    ? undefined
                    : captured.video === "screen"
                      ? local.screen
                      : local.video;
        if ((captured.audio && !audio) || (captured.video && !video)) invalid();
        if (s.captures.has(this.id))
            throw new BrowserSdkError("conflict", "read-only");
        const reservation = {};
        s.captures.set(this.id, reservation);
        const release = () => {
            if (s.captures.get(this.id) === reservation)
                s.captures.delete(this.id);
        };
        let capture: BrowserMediaCapture | BrowserCaptureHandle | undefined;
        try {
            const state: BrowserMediaCaptureOptions["state"] = (
                state,
                error,
            ) => {
                if (state === "closed") release();
                captured.state?.(
                    state,
                    error ? translated(error, "read-only") : undefined,
                );
            };
            capture = await s.cleanup.track(
                native instanceof BrowserRtcConnection
                    ? native.capture({ ...captured, state }, budget.options())
                    : BrowserMediaCapture.open(native, {
                          audioStreamId: audio,
                          videoStreamId: video,
                          videoSource: captured.video,
                          audioDeviceId: captured.audioDeviceId,
                          videoDeviceId: captured.videoDeviceId,
                          stream: captured.stream,
                          audioNode: captured.audioNode,
                          videoCanvas: captured.videoCanvas,
                          videoElement: captured.videoElement,
                          state,
                          ...budget.options(),
                      }),
            );
            s.observe(peer, epoch);
            const owner = capture;
            return Object.freeze({
                get closed() {
                    return owner.closed;
                },
                pause: () => owner.pause(),
                resume: async () => {
                    try {
                        await owner.resume();
                    } catch (error) {
                        throw translated(error, "read-only");
                    }
                },
                close: () => owner.close(),
            });
        } catch (error) {
            release();
            capture?.close();
            throw translated(error, "read-only");
        }
    }
    /** Decoded frames route to the owned renderer without protocol callbacks in app code. */
    async render(
        input: {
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
        },
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserRenderHandle> {
        if (
            !input ||
            (input.audio !== undefined && typeof input.audio !== "boolean") ||
            (input.audioOutput !== undefined && (input.audioOutput !== "element" || input.audio === false)) ||
            (input.onReplacementAudio !== undefined && typeof input.onReplacementAudio !== "function") ||
            (input.onReplacementVideo !== undefined && typeof input.onReplacementVideo !== "function") ||
            (input.video !== undefined &&
                (!Array.isArray(input.video) || input.video.length > 8))
        )
            invalid();
        const video: Record<string, HTMLCanvasElement> = {};
        for (const v of input.video ?? []) {
            if (
                !v ||
                !(v.stream instanceof BrowserStream) ||
                !v.stream.belongs(
                    this.client,
                    this.conversationId,
                    this.sessionId,
                    this.id,
                ) ||
                Object.hasOwn(video, v.stream.id)
            )
                invalid();
            video[v.stream.id] = v.canvas;
        }
        const audio = input.audio,
            volume = input.volume,
            audioOutput = input.audioOutput,
            onReplacementAudio = input.onReplacementAudio,
            onReplacementVideo = input.onReplacementVideo,
            budget = new Budget(options),
            { native, s, peer, epoch } = await this.native(
                budget.options() as BrowserSdkRequestOptions,
            );
        if (s.renderers.has(this.id))
            throw new BrowserSdkError("conflict", "read-only");
        if ((audioOutput || onReplacementAudio || onReplacementVideo) && !(native instanceof BrowserRtcConnection))
            throw new BrowserSdkError("unsupported", "read-only");
        let renderer: BrowserMediaRenderer | BrowserRenderHandle | undefined;
        try {
            renderer = await s.cleanup.track(
                native instanceof BrowserRtcConnection
                    ? native.render({ audio, video, volume, audioOutput, onReplacementAudio, onReplacementVideo }, budget.options())
                    : BrowserMediaRenderer.open(native, {
                          audio,
                          video,
                          volume,
                          ...budget.options(),
                      }),
            );
            s.observe(peer, epoch);
            if (s.renderers.has(this.id))
                throw new BrowserSdkError("conflict", "read-only");
            s.renderers.set(this.id, renderer);
            const owner = renderer;
            void renderer.finished
                .finally(() => {
                    if (s.renderers.get(this.id) === owner)
                        s.renderers.delete(this.id);
                })
                .catch(() => {});
            const finished = renderer.finished.catch((error) => {
                throw translated(error, "read-only");
            });
            void finished.catch(() => {});
            const retirement = preserveRenderRetirement(
                this.id,
                owner.retirement,
            ).catch((error) => {
                throw translated(error, "read-only");
            });
            void retirement.catch(() => {});
            return Object.freeze({
                finished,
                retirement,
                get diagnostics() {
                    const v = owner.diagnostics;
                    return Object.freeze({
                        closed: v.closed,
                        paused: v.paused,
                        audio: v.audio,
                        video: v.video,
                    });
                },
                pause: () => owner.pause(),
                resume: async () => {
                    try {
                        await owner.resume();
                    } catch (error) {
                        throw translated(error, "read-only");
                    }
                },
                close: () => owner.close(),
            });
        } catch (error) {
            renderer?.close();
            throw translated(error, "read-only");
        }
    }
}
export class BrowserStream {
    constructor(
        private readonly client: BrowserSdkClient,
        readonly conversationId: ConversationId,
        readonly sessionId: SessionId,
        readonly connectionId: ConnectionId,
        readonly id: StreamId,
    ) {
        Object.freeze(this);
    }
    /** @internal Only validates handle parentage, never current authority. */
    belongs(
        client: BrowserSdkClient,
        cid: ConversationId,
        sid: SessionId,
        connid: ConnectionId,
    ) {
        return (
            this.client === client &&
            this.conversationId === cid &&
            this.sessionId === sid &&
            this.connectionId === connid
        );
    }
    async refresh(
        options: BrowserSdkRequestOptions,
    ): Promise<BrowserStreamSnapshot> {
        const v = (
            await current(this.client).snapshot(this.conversationId, options)
        ).streams.get(
            JSON.stringify([this.sessionId, this.connectionId, this.id]),
        );
        if (
            !v ||
            v.sessionId !== this.sessionId ||
            v.connectionId !== this.connectionId
        )
            throw new BrowserSdkError("receipt-unavailable", "read-only");
        return v;
    }
}
