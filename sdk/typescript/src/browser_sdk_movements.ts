import { WEBRTC_BRIDGE_OPT_IN } from "./browser_webrtc_public_video_bridge.js";
import {
    replacementVideo,
    type ReplacementVideo,
} from "./replacement_video.js";
import { fields } from "./browser_sdk_sessions.js";
import { nativeCut } from "./browser_native_activation.js";
import {
    canonicalJson,
    jsonObject,
    type Json,
    type JsonObject,
} from "./uctp_json.js";
import { identifier } from "./uctp_wire.js";
import type { BrowserOperationReference } from "./browser_transport_client.js";
import type { BrowserConnection, BrowserOperation } from "./browser_sdk.js";
import type {
    BrowserConsultationResult,
    BrowserTopologyChange,
    TransitionReference,
} from "./browser_sdk_consultations.js";
import type {
    ConnectionId,
    ParticipantId,
    SdkId,
    SdkRevision,
} from "./sdk_identity.js";

export type EndpointId = SdkId<"endpoint">;
export type DeviceId = SdkId<"device">;
export type BrowserHandoffRole =
    | { readonly scope: "session" }
    | {
          readonly scope: "conversation";
          readonly expectedConversationRevision: SdkRevision<"conversation">;
      };
export interface BrowserHandoffInput {
    readonly via: ConnectionId;
    readonly from: ParticipantId;
    readonly to: ParticipantId;
    readonly retain: ConnectionId;
    readonly candidate?: ConnectionId;
    readonly outgoing: "leave" | "observe";
    readonly role: BrowserHandoffRole;
    readonly expectedTopologyRevision: SdkRevision<"topology">;
    readonly consultation?: BrowserOperation<BrowserConsultationResult>;
    /** Original completed offer record supplied by the consenting target. */
    readonly policyRef?: string;
}
export type BrowserMoveTarget =
    | { readonly endpoint: EndpointId; readonly candidate?: never }
    | { readonly candidate: ConnectionId; readonly endpoint?: never };
export interface BrowserMoveInput {
    readonly video?: ReplacementVideo;
    /** Explicit original signed private-decode overlap; never a later media option. */
    readonly receiverVideoBridge?:"webrtc-precut-private-decode";
    readonly retain: ConnectionId;
    readonly target: BrowserMoveTarget;
    readonly expectedTopologyRevision: SdkRevision<"topology">;
}
export interface BrowserHandoffRoleChange {
    readonly participantRevision: number;
    readonly roleScope: "session" | "conversation";
    readonly outgoing: "leave" | "observe";
    readonly sourceParticipant: ParticipantId;
    readonly targetParticipant: ParticipantId;
    readonly cleanup: "pending" | "not_requested";
}
export interface BrowserHandoffResult extends BrowserTopologyChange {
    readonly roleChange?: BrowserHandoffRoleChange;
    /** Set only when the request asked for Conversation roles and none changed. */
    readonly conversationRolesNotApplied?:
        | "conversation-changed"
        | "requester-not-manager";
}
export interface BrowserMoveBindingObservation {
    readonly generation: number;
    readonly participantId: ParticipantId;
    readonly membershipEpoch: number;
    readonly endpointId: EndpointId;
    readonly deviceId: DeviceId;
}
export interface BrowserMoveResult extends BrowserTopologyChange {
    readonly activationState: "ready" | "stopped" | null;
    readonly connection: BrowserConnection;
    readonly binding: BrowserMoveBindingObservation;
}
type SavedRole =
    | { readonly scope: "session" }
    | {
          readonly scope: "conversation";
          readonly expected_conversation_revision: SdkRevision<"conversation">;
      };
type SavedTarget =
    | { readonly kind: "endpoint"; readonly id: EndpointId }
    | { readonly kind: "candidate"; readonly id: ConnectionId };
export type BrowserMovementContinuation =
    | {
          readonly kind: "handoff";
          readonly retained_connection_id: ConnectionId;
          readonly source_participant: ParticipantId;
          readonly target_participant: ParticipantId;
          readonly candidate?: ConnectionId | null;
          readonly role: SavedRole;
          readonly outgoing: "leave" | "observe";
      }
    | {
          readonly kind: "replacement";
          readonly retained_connection_id: ConnectionId;
          readonly target: SavedTarget;
      };
export const movementCommand = (value: string) =>
    ["session.handoff", "connection.replace"].includes(value);
const positive = (value: unknown): value is number =>
    typeof value === "number" && Number.isSafeInteger(value) && value > 0;
const revision = (value: unknown): value is number =>
    typeof value === "number" &&
    Number.isSafeInteger(value) &&
    value >= 0 &&
    value < Number.MAX_SAFE_INTEGER;
function savedRole(value: Json, bad: () => never): SavedRole {
    if (!jsonObject(value)) return bad();
    if (value.scope === "session") fields(value, ["scope"], bad);
    else if (
        value.scope === "conversation" &&
        revision(value.expected_conversation_revision)
    )
        fields(value, ["scope", "expected_conversation_revision"], bad);
    else return bad();
    return value as unknown as SavedRole;
}
export function movementContinuation(
    value: Json | undefined,
    key: BrowserOperationReference,
    bad: () => never,
): BrowserMovementContinuation {
    if (
        !value ||
        !jsonObject(value) ||
        !identifier(value.retained_connection_id) ||
        value.retained_connection_id === key.scope.connectionId
    )
        return bad();
    if (key.command === "session.handoff") {
        fields(
            value,
            [
                "kind",
                "retained_connection_id",
                "source_participant",
                "target_participant",
                "candidate",
                "role",
                "outgoing",
            ],
            bad,
        );
        if (
            value.kind !== "handoff" ||
            !identifier(value.source_participant) ||
            !identifier(value.target_participant) ||
            value.source_participant === value.target_participant ||
            !["leave", "observe"].includes(value.outgoing as string) ||
            (value.candidate !== undefined &&
                value.candidate !== null &&
                (!identifier(value.candidate) ||
                    value.candidate === key.scope.connectionId ||
                    value.candidate === value.retained_connection_id))
        )
            return bad();
        savedRole(value.role, bad);
    } else {
        fields(value, ["kind", "retained_connection_id", "target"], bad);
        if (
            key.command !== "connection.replace" ||
            value.kind !== "replacement" ||
            !jsonObject(value.target)
        )
            return bad();
        fields(value.target, ["kind", "id"], bad);
        if (
            !identifier(value.target.id) ||
            !["endpoint", "candidate"].includes(value.target.kind as string) ||
            (value.target.kind === "candidate" &&
                (value.target.id === key.scope.connectionId ||
                    value.target.id === value.retained_connection_id))
        )
            return bad();
    }
    return value as unknown as BrowserMovementContinuation;
}
export function handoffIntent(input: BrowserHandoffInput, bad: () => never) {
    fields(
        input,
        [
            "via",
            "from",
            "to",
            "retain",
            "candidate",
            "outgoing",
            "role",
            "expectedTopologyRevision",
            "consultation",
            "policyRef",
        ],
        bad,
    );
    if (
        !identifier(input.via) ||
        !identifier(input.retain) ||
        input.via === input.retain ||
        !identifier(input.from) ||
        !identifier(input.to) ||
        input.from === input.to ||
        !["leave", "observe"].includes(input.outgoing) ||
        !revision(input.expectedTopologyRevision) ||
        (input.policyRef !== undefined && !identifier(input.policyRef)) ||
        (input.candidate !== undefined &&
            (!identifier(input.candidate) ||
                input.candidate === input.via ||
                input.candidate === input.retain))
    )
        return bad();
    fields(
        input.role,
        input.role?.scope === "session"
            ? ["scope"]
            : ["scope", "expectedConversationRevision"],
        bad,
    );
    const role =
        input.role?.scope === "session"
            ? { scope: "session" }
            : input.role?.scope === "conversation" &&
                revision(input.role.expectedConversationRevision)
              ? {
                    scope: "conversation",
                    expected_conversation_revision:
                        input.role.expectedConversationRevision,
                }
              : bad();
    const body: JsonObject = {
        source_participant: input.from,
        target_participant: input.to,
        retained_connid: input.retain,
        outgoing: input.outgoing,
        role_scope: role.scope,
        ...(input.policyRef === undefined
            ? {}
            : { policy_ref: input.policyRef }),
        ...(input.candidate === undefined
            ? {}
            : { candidate_connid: input.candidate }),
        ...(role.expected_conversation_revision === undefined
            ? {}
            : {
                  expected_conversation_revision:
                      role.expected_conversation_revision,
              }),
    };
    const context = {
        kind: "handoff",
        retained_connection_id: input.retain,
        source_participant: input.from,
        target_participant: input.to,
        candidate: input.candidate ?? null,
        role,
        outgoing: input.outgoing,
    } as BrowserMovementContinuation;
    return {
        body,
        context,
        via: input.via,
        expected: input.expectedTopologyRevision,
    };
}
export function moveIntent(
    input: BrowserMoveInput,
    via: ConnectionId,
    bad: () => never,
) {
    fields(
        input,
        ["retain", "target", "expectedTopologyRevision", "video", "receiverVideoBridge"],
        bad,
    );
    if (
        !identifier(input.retain) ||
        input.retain === via ||
        !revision(input.expectedTopologyRevision)
    )
        return bad();
    fields(input.target, ["endpoint", "candidate"], bad);
    if (Object.keys(input.target).length !== 1) return bad();
    const endpoint = Object.hasOwn(input.target, "endpoint"),
        target = endpoint ? input.target.endpoint : input.target.candidate;
    if (
        !identifier(target) ||
        (!endpoint && (target === via || target === input.retain))
    )
        return bad();
    const video=input.video===undefined?undefined:replacementVideo(input.video,bad);
    if(input.receiverVideoBridge!==undefined) {
        if(input.receiverVideoBridge!=="webrtc-precut-private-decode"||!video||!Array.isArray(video.publications)||!Array.isArray(video.receivers)||video.publications.length!==1||video.receivers.length!==1||!jsonObject(video.publications[0])||!jsonObject(video.receivers[0])||video.publications[0].replacement===video.receivers[0].replacement)return bad();
    }
    return {
        body: {
            ...(input.receiverVideoBridge?{receiver_video_bridge:{...WEBRTC_BRIDGE_OPT_IN}}:{}),
            retained_connid: input.retain,
            ...(video===undefined?{}:{video}),
            ...(endpoint
                ? { endpoint_id: target }
                : { candidate_connid: target }),
        } as JsonObject,
        context: {
            kind: "replacement",
            retained_connection_id: input.retain,
            target: { kind: endpoint ? "endpoint" : "candidate", id: target },
        } as BrowserMovementContinuation,
        expected: input.expectedTopologyRevision,
    };
}
export function movementCompletion(
    value: Json,
    key: TransitionReference,
    bad: () => never,
) {
    if (
        !jsonObject(value) ||
        new TextEncoder().encode(canonicalJson(value)).length > 32768
    )
        return bad();
    fields(
        value,
        [
            "retained_connection_ids",
            "admitted_connection_ids",
            "retired_connection_ids",
            "session_revision",
            "conversation_revision",
            ...(key.command === "session.handoff"
                ? [
                      "native_handoff",
                      "conversation_roles",
                      "conversation_roles_reason",
                  ]
                : [
                      "connection_id",
                      "replaces",
                      "generation",
                      "participant_id",
                      "membership_epoch",
                      "endpoint_id",
                      "device_id",
                      "readiness",
                      "activation_state",
                      "physical_readiness",
                      "native_activation",
                  ]),
        ],
        bad,
    );
    const lists = [
        value.retained_connection_ids,
        value.admitted_connection_ids,
        value.retired_connection_ids,
    ];
    if (
        lists.some(
            (list) =>
                !Array.isArray(list) || list.some((id) => !identifier(id)),
        )
    )
        return bad();
    const stopped =
        key.command === "connection.replace" &&
        value.activation_state === "stopped";
    const [retained, admitted, retired] = lists as string[][],
        all = [...retained, ...admitted, ...retired],
        context = key.continuation;
    if (
        !retained.length ||
        admitted.length !== 1 ||
        all.length > 100 ||
        new Set(retained).size !== retained.length ||
        new Set(retired).size !== retired.length ||
        retained.some((id) => admitted.includes(id) || retired.includes(id)) ||
        admitted.some(
            (id) =>
                retired.includes(id) &&
                !(stopped && id === value.connection_id),
        ) ||
        !positive(value.session_revision) ||
        (value.conversation_revision !== undefined &&
            value.conversation_revision !== null &&
            !positive(value.conversation_revision)) ||
        !context ||
        context.kind === "codec-reconciliation" ||
        !retained.includes(context.retained_connection_id)
    )
        return bad();
    const topology = {
        retained: retained as ConnectionId[],
        admitted: admitted as ConnectionId[],
        retired: retired as ConnectionId[],
        topologyRevision: value.session_revision as SdkRevision<"topology">,
        ...(value.conversation_revision === undefined ||
        value.conversation_revision === null
            ? {}
            : {
                  conversationRevision:
                      value.conversation_revision as SdkRevision<"conversation">,
              }),
    };
    if (key.command === "session.handoff" && context.kind === "handoff") {
        const kept = value.conversation_roles_reason;
        if (
            (kept === undefined) !== (value.conversation_roles === undefined) ||
            (kept !== undefined &&
                (value.conversation_roles !== "not_applied" ||
                    (kept !== "conversation-changed" &&
                        kept !== "requester-not-manager") ||
                    context.role.scope === "session" ||
                    !jsonObject(value.native_handoff))) ||
            (context.candidate !== undefined &&
                context.candidate !== null &&
                admitted[0] !== context.candidate) ||
            admitted[0] === key.scope.connectionId ||
            (context.outgoing === "leave") !==
                retired.includes(key.scope.connectionId!) ||
            (context.role.scope === "session" || kept !== undefined
                ? topology.conversationRevision !== undefined
                : topology.conversationRevision !==
                  context.role.expected_conversation_revision + 1)
        )
            return bad();
        let roleChange: BrowserHandoffRoleChange | undefined;
        const role = value.native_handoff;
        if (role !== undefined && role !== null) {
            if (!jsonObject(role)) return bad();
            fields(
                role,
                [
                    "participant_revision",
                    "role_scope",
                    "outgoing",
                    "source_participant",
                    "target_participant",
                    "cleanup",
                ],
                bad,
            );
            if (
                !positive(role.participant_revision) ||
                role.source_participant !== context.source_participant ||
                role.target_participant !== context.target_participant ||
                role.role_scope !== context.role.scope ||
                role.outgoing !== context.outgoing ||
                role.cleanup !==
                    (context.outgoing === "leave" ? "pending" : "not_requested")
            )
                return bad();
            roleChange = {
                participantRevision: role.participant_revision,
                roleScope: context.role.scope,
                outgoing: context.outgoing,
                sourceParticipant: context.source_participant,
                targetParticipant: context.target_participant,
                cleanup: role.cleanup,
            };
        }
        return {
            ...topology,
            kind: "handoff" as const,
            ...(roleChange === undefined ? {} : { roleChange }),
            ...(kept === undefined ? {} : {
                      conversationRolesNotApplied: kept as
                          | "conversation-changed"
                          | "requester-not-manager",
                  }),
        };
    }
    const activationState = value.activation_state;
    const activationValid =
        activationState === "ready"
            ? jsonObject(value.readiness) &&
              jsonObject(value.physical_readiness) &&
              canonicalJson(value.readiness) ===
                  canonicalJson(value.physical_readiness) &&
              !retired.includes(value.connection_id as string)
            : activationState === "stopped"
              ? value.readiness === null &&
                jsonObject(value.physical_readiness) &&
                retired.includes(value.connection_id as string)
              : !("activation_state" in value) &&
                !("physical_readiness" in value) &&
                jsonObject(value.readiness);
    if (
        !activationValid ||
        key.command !== "connection.replace" ||
        context.kind !== "replacement" ||
        !identifier(value.connection_id) ||
        value.replaces !== key.scope.connectionId ||
        !retired.includes(value.replaces) ||
        admitted[0] !== value.connection_id ||
        !positive(value.generation) ||
        !positive(value.membership_epoch) ||
        !identifier(value.participant_id) ||
        !identifier(value.endpoint_id) ||
        !identifier(value.device_id) ||
        topology.conversationRevision !== undefined ||
        (context.target.kind === "endpoint"
            ? value.endpoint_id !== context.target.id
            : value.connection_id !== context.target.id)
    )
        return bad();
    movementActivation(value, key, bad);
    return {
        ...topology,
        kind: "replacement" as const,
        activationState: (activationState ?? null) as
            "ready" | "stopped" | null,
        connectionId: value.connection_id as ConnectionId,
        binding: {
            generation: value.generation,
            participantId: value.participant_id as ParticipantId,
            membershipEpoch: value.membership_epoch,
            endpointId: value.endpoint_id as EndpointId,
            deviceId: value.device_id as DeviceId,
        },
    };
}

// Historical metadata only; negotiated physical readers still validate exact
// incarnation/handle bindings before assigning actual packet membership.
function movementActivation(
    value: JsonObject,
    key: TransitionReference,
    bad: () => never,
): void {
    if (!("activation_state" in value)) {
        if ("native_activation" in value) bad();
        return;
    }
    if (!("native_activation" in value)) return bad();
    const v = value.native_activation;
    if (v === null && value.activation_state === "stopped") return;
    if (!jsonObject(v) || !jsonObject(value.physical_readiness)) return bad();
    fields(
        v,
        [
            "profile",
            "operation_record_id",
            "operation_id",
            "source_connection_id",
            "target_connection_id",
            "target_generation",
            "stream_revision",
            "audience",
        ],
        bad,
    );
    if (
        v.profile !== "connect/native-public-sequence-cut/1" ||
        !identifier(v.operation_record_id) ||
        v.operation_id !== key.operationId ||
        v.source_connection_id !== key.scope.connectionId ||
        v.source_connection_id !== value.replaces ||
        v.target_connection_id !== value.connection_id ||
        v.source_connection_id === v.target_connection_id ||
        v.target_generation !== value.generation ||
        !positive(v.stream_revision) ||
        v.stream_revision <= 2 ||
        v.stream_revision !== value.physical_readiness.stream_revision ||
        !jsonObject(v.audience)
    )
        return bad();
    const audience = v.audience;
    if (audience.scope === "private-consultation") {
        fields(audience, ["scope", "original_operation"], bad);
        if (!identifier(audience.original_operation)) bad();
    } else if (audience.scope === "unsupported") {
        fields(audience, ["scope", "reason"], bad);
        if (audience.reason !== "non-native-adapter") bad();
    } else {
        fields(audience, ["scope", "streams"], bad);
        if (
            audience.scope !== "public" ||
            !Array.isArray(audience.streams) ||
            audience.streams.length < 1 ||
            audience.streams.length > 32 ||
            !Array.isArray(value.physical_readiness.streams)
        )
            return bad();
        const ids = new Set(),
            handles = new Set(),
            physical = new Set();
        for (const valueCut of audience.streams) {
            let cut;
            try {
                cut = nativeCut(valueCut);
            } catch {
                return bad();
            }
            if (
                !value.physical_readiness.streams.includes(cut.stream_id) ||
                ids.has(cut.stream_id) ||
                handles.has(cut.stream_local_id) ||
                physical.has(cut.physical_incarnation)
            )
                return bad();
            ids.add(cut.stream_id);
            handles.add(cut.stream_local_id);
            physical.add(cut.physical_incarnation);
        }
    }
}
