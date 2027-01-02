/** The named functions of the application HTTP operations, for the current
 * clients. One call is one request. Nothing here retries, stores, pages or
 * waits; the server's refusal reaches the caller through the carrier. */
import { ConnectError } from "./errors.js";
import { decodeResponse } from "./protocol.js";
import { TASK_PROFILE, type TaskCommand, type TaskOutcome } from "./tasks.js";
import type {
    ArtifactLink,
    CopiedCallRelease,
    MembershipAction,
    MessageAudience,
    ObservationQuery,
    Outcome,
    OutcomeData,
} from "./types.js";
import { identifier } from "./uctp_wire.js";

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
export type ApplicationOperationBody = { readonly op: string } & Record<
    string,
    unknown
>;
export interface ApplicationByteAddress {
    readonly conversationId: string;
    readonly fileId: string;
    readonly link?: ArtifactLink;
    readonly offset: number;
}
/** How one package carries a request. It owns sign-in, deadline and errors. */
export interface ApplicationCarrier {
    /** The exact `POST /v1/operations` body; answers `{kind, data}`. */
    operation(
        body: ApplicationOperationBody,
        changing: boolean,
        options: ApplicationReadOptions,
    ): Promise<unknown>;
    download(
        address: ApplicationByteAddress & { readonly limit: number },
        options: ApplicationReadOptions,
    ): Promise<ApplicationBytes>;
    /** Answers `{kind: "artifact", data}`. */
    upload(
        address: ApplicationByteAddress & {
            readonly data: Uint8Array;
            readonly requestId: string;
        },
        options: ApplicationReadOptions,
    ): Promise<unknown>;
    /** A request that this package will not form. Nothing was sent. */
    invalid(): never;
    /** An answer of another kind or shape than the function's. */
    protocol(): never;
}
export type RoutePurpose = "session" | "message";
export type RouteDirection = "outgoing" | "incoming";
export type RouteMedium =
    "audio" | "video" | "screen" | "data" | "messages" | "files";
export type EndpointTransport =
    | "quic"
    | "webtransport"
    | "webrtc"
    | "sip"
    | "telephone"
    | "sms"
    | "vapi_voice"
    | "vapi_chat";
export interface ParticipantRoute {
    conversation_id: string;
    conversation_revision: number;
    participant_id: string;
    membership_epoch: number;
    reason: string;
    selected: Record<string, unknown> | null;
    candidates: Record<string, unknown>[];
}
type HistoryResources = Extract<
    MembershipAction,
    { action: "share_history" }
>["resources"];
type MemberKind = Extract<MembershipAction, { action: "invite" }>["kind"];

const natural = (value: unknown): value is number =>
    Number.isSafeInteger(value) && Number(value) >= 0;
// The server's own type for list limits, waits and lifetimes.
const u32 = (value: unknown): value is number =>
    natural(value) && value <= 4294967295;
const positive = (value: unknown, maximum: number): value is number =>
    natural(value) && value >= 1 && value <= maximum;
const bytes = (value: unknown, maximum: number): value is Uint8Array =>
    value instanceof Uint8Array &&
    value.byteLength > 0 &&
    value.byteLength <= maximum;
const record = (value: unknown): value is Record<string, unknown> =>
    !!value && typeof value === "object" && !Array.isArray(value);
/** Standard padded base64 for the JSON forms of file data. */
export function applicationBase64(data: Uint8Array): string {
    let text = "";
    for (let at = 0; at < data.byteLength; at += 0x8000)
        text += String.fromCharCode(...data.subarray(at, at + 0x8000));
    return btoa(text);
}

class Calls {
    constructor(private readonly carrier: ApplicationCarrier) {}
    check(condition: boolean): void {
        if (!condition) this.carrier.invalid();
    }
    id(...values: unknown[]): void {
        for (const value of values) this.check(identifier(value));
    }
    /** The caller's saved id of a changing call. */
    saved(options: ApplicationMutationOptions): string {
        this.check(
            record(options) &&
                identifier(options.operationId) &&
                options.extensions === undefined,
        );
        return options.operationId;
    }
    decode<K extends keyof OutcomeData>(
        kind: K,
        value: unknown,
    ): OutcomeData[K] {
        try {
            return decodeResponse(
                { profile: "connect-control/1", result: { Ok: value } },
                kind as Outcome["kind"],
            ).data as OutcomeData[K];
        } catch (error) {
            if (error instanceof ConnectError) return this.carrier.protocol();
            throw error;
        }
    }
    async read<K extends keyof OutcomeData>(
        kind: K,
        body: ApplicationOperationBody,
        options: ApplicationReadOptions,
    ): Promise<OutcomeData[K]> {
        return this.decode(
            kind,
            await this.carrier.operation(body, false, options),
        );
    }
    async change<K extends keyof OutcomeData>(
        kind: K,
        body: ApplicationOperationBody,
        options: ApplicationMutationOptions,
    ): Promise<OutcomeData[K]> {
        return this.decode(
            kind,
            await this.carrier.operation(body, true, options),
        );
    }
    download(
        address: ApplicationByteAddress & { readonly limit: number },
        options: ApplicationReadOptions,
    ): Promise<ApplicationBytes> {
        return this.carrier.download(address, options);
    }
    async upload(
        address: ApplicationByteAddress & {
            readonly data: Uint8Array;
            readonly requestId: string;
        },
        options: ApplicationReadOptions,
    ): Promise<OutcomeData["artifact"]> {
        return this.decode(
            "artifact",
            await this.carrier.upload(address, options),
        );
    }
    route(value: unknown): ParticipantRoute {
        if (
            !record(value) ||
            value.kind !== "participant_route" ||
            !record(value.data)
        )
            return this.carrier.protocol();
        const data = value.data;
        if (
            !identifier(data.conversation_id) ||
            !identifier(data.participant_id) ||
            !natural(data.conversation_revision) ||
            !natural(data.membership_epoch) ||
            typeof data.reason !== "string" ||
            !(data.selected === null || record(data.selected)) ||
            !Array.isArray(data.candidates) ||
            !data.candidates.every(record)
        )
            return this.carrier.protocol();
        return data as unknown as ParticipantRoute;
    }
    get raw(): ApplicationCarrier {
        return this.carrier;
    }
}
const link = (calls: Calls, value: ArtifactLink): void =>
    calls.check(
        record(value) &&
            identifier(value.conversation_id) &&
            identifier(value.artifact_id) &&
            typeof value.path === "string" &&
            value.path.length > 0 &&
            value.path.length <= 8192,
    );

/** Functions of the client itself. */
export function applicationClientFunctions(carrier: ApplicationCarrier) {
    const calls = new Calls(carrier);
    return Object.freeze({
        availability: Object.freeze({
            set: (
                input: {
                    readonly state: "available" | "unavailable";
                    readonly preferredRoute?: string;
                    readonly expiresAt: number;
                },
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.check(
                    record(input) &&
                        typeof input.state === "string" &&
                        (input.preferredRoute === undefined ||
                            typeof input.preferredRoute === "string") &&
                        natural(input.expiresAt),
                );
                return calls.change(
                    "availability",
                    {
                        op: "availability_set",
                        request_id,
                        state: input.state,
                        preferred_route: input.preferredRoute ?? null,
                        expires_at: input.expiresAt,
                    },
                    options,
                );
            },
            get: (identityId: string, options: ApplicationReadOptions) => {
                calls.id(identityId);
                return calls.read(
                    "availability",
                    { op: "availability_get", identity_id: identityId },
                    options,
                );
            },
        }),
        contacts: Object.freeze({
            startPairing: (
                peerIdentityId: string,
                expiresAt: number,
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.id(peerIdentityId);
                calls.check(natural(expiresAt));
                return calls.change(
                    "contact_pairing",
                    {
                        op: "contact_pairing_start",
                        request_id,
                        peer_identity_id: peerIdentityId,
                        expires_at: expiresAt,
                    },
                    options,
                );
            },
            completePairing: (
                pairingId: string,
                challenge: string,
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.id(pairingId);
                calls.check(typeof challenge === "string" && !!challenge);
                return calls.change(
                    "contact_pairing",
                    {
                        op: "contact_pairing_complete",
                        request_id,
                        pairing_id: pairingId,
                        challenge,
                    },
                    options,
                );
            },
            revokePairing: (
                pairingId: string,
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.id(pairingId);
                return calls.change(
                    "contact_pairing",
                    {
                        op: "contact_pairing_revoke",
                        request_id,
                        pairing_id: pairingId,
                    },
                    options,
                );
            },
            state: (peerIdentityId: string, options: ApplicationReadOptions) => {
                calls.id(peerIdentityId);
                return calls.read(
                    "contact",
                    { op: "contact_state", peer_identity_id: peerIdentityId },
                    options,
                );
            },
        }),
        inbox: Object.freeze({
            /** One request. The server holds the wait; nothing loops here. */
            read: (
                input: {
                    readonly cursor?: string;
                    readonly limit: number;
                    readonly waitMs: number;
                },
                options: ApplicationReadOptions,
            ) => {
                calls.check(
                    record(input) &&
                        (input.cursor === undefined ||
                            typeof input.cursor === "string") &&
                        u32(input.limit) &&
                        u32(input.waitMs),
                );
                return calls.read(
                    "inbox",
                    {
                        op: "inbox",
                        cursor: input.cursor ?? null,
                        limit: input.limit,
                        wait_ms: input.waitMs,
                    },
                    options,
                );
            },
        }),
        tasks: Object.freeze({
            /** One connect-task/1 command. It carries its own request id. */
            command: async (
                command: TaskCommand,
                options: ApplicationReadOptions,
            ): Promise<TaskOutcome> => {
                calls.check(
                    record(command) && typeof command.action === "string",
                );
                // A command with a request id of its own changes something.
                return calls.decode(
                    "task",
                    await carrier.operation(
                        {
                            op: "task",
                            request: { task_profile: TASK_PROFILE, command },
                        },
                        typeof (command as { request_id?: unknown })
                            .request_id === "string",
                        options,
                    ),
                );
            },
        }),
        resolve: (address: string, options: ApplicationReadOptions) => {
            calls.check(typeof address === "string" && !!address);
            return calls.read("identity", { op: "resolve", address }, options);
        },
        /** What another address can do. Not `capabilities` of this package. */
        capabilitiesOf: (
            address: string,
            conversationId: string | undefined,
            options: ApplicationReadOptions,
        ) => {
            calls.check(typeof address === "string" && !!address);
            if (conversationId !== undefined) calls.id(conversationId);
            return calls.read(
                "capabilities",
                {
                    op: "capabilities",
                    address,
                    conversation_id: conversationId ?? null,
                },
                options,
            );
        },
        browserBinding: (
            input: {
                readonly conversationId?: string;
                readonly sessionId?: string;
            },
            options: ApplicationReadOptions,
        ) => {
            calls.check(
                record(input) &&
                    (input.conversationId === undefined) ===
                        (input.sessionId === undefined),
            );
            if (input.conversationId !== undefined)
                calls.id(input.conversationId, input.sessionId);
            return calls.read(
                "browser_binding",
                {
                    op: "browser_binding",
                    ...(input.conversationId === undefined
                        ? {}
                        : {
                              conversation_id: input.conversationId,
                              session_id: input.sessionId,
                          }),
                },
                options,
            );
        },
        health: (options: ApplicationReadOptions) =>
            calls.read("health", { op: "health" }, options),
        /** Invitations to Conversations. Not the live Session invitations. */
        membershipInvitations: (
            input: { readonly after?: string; readonly limit: number },
            options: ApplicationReadOptions,
        ) => {
            calls.check(
                record(input) &&
                    (input.after === undefined ||
                        typeof input.after === "string") &&
                    // The server gives at most 100 invitations for one call.
                    positive(input.limit, 100),
            );
            return calls.read(
                "membership_invitations",
                {
                    op: "membership_invitations",
                    after: input.after ?? null,
                    limit: input.limit,
                },
                options,
            );
        },
    });
}

/** Functions of one Conversation. */
export function applicationConversationFunctions(
    carrier: ApplicationCarrier,
    conversation_id: string,
) {
    const calls = new Calls(carrier);
    const member = (
        change: MembershipAction,
        expectedRevision: number,
        options: ApplicationMutationOptions,
    ) => {
        const operation_id = calls.saved(options);
        calls.check(natural(expectedRevision));
        return calls.change(
            "membership",
            {
                op: "membership",
                request: {
                    operation_id,
                    conversation_id,
                    expected_revision: expectedRevision,
                    change,
                },
            },
            options,
        );
    };
    const release = (value: CopiedCallRelease) =>
        calls.check(record(value) && typeof value.attestation === "string");
    return Object.freeze({
        files: Object.freeze({
            begin: (
                input: {
                    readonly name: string;
                    readonly mediaType: string;
                    readonly size: number;
                    readonly sha256: string;
                    readonly to: MessageAudience;
                    readonly expiresAt?: number;
                },
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.check(
                    record(input) &&
                        typeof input.name === "string" &&
                        typeof input.mediaType === "string" &&
                        natural(input.size) &&
                        typeof input.sha256 === "string" &&
                        (input.to === "all" ||
                            (Array.isArray(input.to) &&
                                input.to.every(identifier))) &&
                        (input.expiresAt === undefined ||
                            natural(input.expiresAt)),
                );
                return calls.change(
                    "artifact",
                    {
                        op: "artifact_begin",
                        to: input.to,
                        request_id,
                        conversation_id,
                        name: input.name,
                        media_type: input.mediaType,
                        size: input.size,
                        sha256: input.sha256,
                        ...(input.expiresAt === undefined
                            ? {}
                            : { expires_at: input.expiresAt }),
                    },
                    options,
                );
            },
            /** At most 32 KiB for one call; the JSON form carries base64. */
            append: (
                fileId: string,
                offset: number,
                data: Uint8Array,
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                calls.check(natural(offset) && bytes(data, 1024 * 1024));
                return calls.change(
                    "artifact",
                    {
                        op: "artifact_append",
                        request_id,
                        conversation_id,
                        artifact_id: fileId,
                        offset,
                        data: applicationBase64(data),
                    },
                    options,
                );
            },
            finish: (fileId: string, options: ApplicationMutationOptions) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                return calls.change(
                    "artifact",
                    {
                        op: "artifact_finish",
                        request_id,
                        conversation_id,
                        artifact_id: fileId,
                    },
                    options,
                );
            },
            delete: (fileId: string, options: ApplicationMutationOptions) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                return calls.change(
                    "artifact",
                    {
                        op: "artifact_delete",
                        request_id,
                        conversation_id,
                        artifact_id: fileId,
                    },
                    options,
                );
            },
            read: (
                fileId: string,
                offset: number,
                limit: number,
                options: ApplicationReadOptions,
            ) => {
                calls.id(fileId);
                calls.check(natural(offset) && positive(limit, 1024 * 1024));
                return calls.read(
                    "artifact_chunk",
                    {
                        op: "artifact_get",
                        conversation_id,
                        artifact_id: fileId,
                        offset,
                        limit,
                    },
                    options,
                );
            },
            inspect: (fileId: string, options: ApplicationReadOptions) => {
                calls.id(fileId);
                return calls.read(
                    "artifact",
                    {
                        op: "artifact_inspect",
                        conversation_id,
                        artifact_id: fileId,
                    },
                    options,
                );
            },
            issueUploadLink: (
                fileId: string,
                expiresIn: number,
                options: ApplicationReadOptions,
            ) => {
                calls.id(fileId);
                calls.check(u32(expiresIn));
                return calls.read(
                    "artifact_link",
                    {
                        op: "artifact_upload_link",
                        conversation_id,
                        artifact_id: fileId,
                        expires_in: expiresIn,
                    },
                    options,
                );
            },
            issueDownloadLink: (
                fileId: string,
                messageId: string,
                expiresIn: number,
                options: ApplicationReadOptions,
            ) => {
                calls.id(fileId, messageId);
                calls.check(u32(expiresIn));
                return calls.read(
                    "artifact_link",
                    {
                        op: "artifact_download_link",
                        conversation_id,
                        artifact_id: fileId,
                        message_id: messageId,
                        expires_in: expiresIn,
                    },
                    options,
                );
            },
            /** The link is a secret. It is sent and never kept or printed. */
            readByLink: (
                fileId: string,
                link: string,
                offset: number,
                limit: number,
                options: ApplicationReadOptions,
            ) => {
                calls.id(fileId);
                calls.check(
                    typeof link === "string" &&
                        !!link &&
                        natural(offset) &&
                        positive(limit, 1024 * 1024),
                );
                return calls.read(
                    "artifact_chunk",
                    {
                        op: "artifact_link_get",
                        conversation_id,
                        artifact_id: fileId,
                        link,
                        offset,
                        limit,
                    },
                    options,
                );
            },
            appendByLink: (
                fileId: string,
                link: string,
                offset: number,
                data: Uint8Array,
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                calls.check(
                    typeof link === "string" &&
                        !!link &&
                        natural(offset) &&
                        bytes(data, 1024 * 1024),
                );
                return calls.change(
                    "artifact",
                    {
                        op: "artifact_link_append",
                        request_id,
                        conversation_id,
                        artifact_id: fileId,
                        link,
                        offset,
                        data: applicationBase64(data),
                    },
                    options,
                );
            },
            /** Raw bytes on the byte route, at most 1 MiB for one call. */
            download: (
                fileId: string,
                offset: number,
                limit: number,
                options: ApplicationReadOptions,
            ) => {
                calls.id(fileId);
                calls.check(natural(offset) && positive(limit, 1024 * 1024));
                return calls.download(
                    { conversationId: conversation_id, fileId, offset, limit },
                    options,
                );
            },
            upload: (
                fileId: string,
                offset: number,
                data: Uint8Array,
                options: ApplicationMutationOptions,
            ) => {
                const requestId = calls.saved(options);
                calls.id(fileId);
                calls.check(natural(offset) && bytes(data, 1024 * 1024));
                return calls.upload(
                    {
                        conversationId: conversation_id,
                        fileId,
                        offset,
                        data,
                        requestId,
                    },
                    options,
                );
            },
            downloadByLink: (
                value: ArtifactLink,
                offset: number,
                limit: number,
                options: ApplicationReadOptions,
            ) => {
                link(calls, value);
                calls.check(
                    value.conversation_id === conversation_id &&
                        natural(offset) &&
                        positive(limit, 1024 * 1024),
                );
                return calls.download(
                    {
                        conversationId: conversation_id,
                        fileId: value.artifact_id,
                        link: value,
                        offset,
                        limit,
                    },
                    options,
                );
            },
            uploadByLink: (
                value: ArtifactLink,
                offset: number,
                data: Uint8Array,
                options: ApplicationMutationOptions,
            ) => {
                const requestId = calls.saved(options);
                link(calls, value);
                calls.check(
                    value.conversation_id === conversation_id &&
                        natural(offset) &&
                        bytes(data, 1024 * 1024),
                );
                return calls.upload(
                    {
                        conversationId: conversation_id,
                        fileId: value.artifact_id,
                        link: value,
                        offset,
                        data,
                        requestId,
                    },
                    options,
                );
            },
        }),
        context: Object.freeze({
            deliveries: (
                input: { readonly before?: string; readonly limit: number },
                options: ApplicationReadOptions,
            ) => {
                calls.check(
                    record(input) &&
                        (input.before === undefined ||
                            typeof input.before === "string") &&
                        u32(input.limit),
                );
                return calls.read(
                    "context_deliveries",
                    {
                        op: "context_deliveries",
                        conversation_id,
                        before: input.before ?? null,
                        limit: input.limit,
                    },
                    options,
                );
            },
            view: (limit: number, options: ApplicationReadOptions) => {
                calls.check(u32(limit));
                return calls.read(
                    "context_view",
                    { op: "context_view", conversation_id, limit },
                    options,
                );
            },
        }),
        calls: Object.freeze({
            status: (callId: string, options: ApplicationReadOptions) => {
                calls.id(callId);
                return calls.read(
                    "call",
                    { op: "call_status", conversation_id, call_id: callId },
                    options,
                );
            },
            release: (
                callId: string,
                statement: CopiedCallRelease,
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.id(callId);
                release(statement);
                return calls.change(
                    "call",
                    {
                        op: "call_release",
                        request_id,
                        conversation_id,
                        call_id: callId,
                        release: statement,
                    },
                    options,
                );
            },
        }),
        phoneLegs: Object.freeze({
            status: (sipLegId: string, options: ApplicationReadOptions) => {
                calls.id(sipLegId);
                return calls.read(
                    "sip_leg",
                    { op: "sip_status", conversation_id, sip_leg_id: sipLegId },
                    options,
                );
            },
            release: (
                sipLegId: string,
                statement: CopiedCallRelease,
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.id(sipLegId);
                release(statement);
                return calls.change(
                    "sip_leg",
                    {
                        op: "sip_release",
                        request_id,
                        conversation_id,
                        sip_leg_id: sipLegId,
                        release: statement,
                    },
                    options,
                );
            },
        }),
        providerStatus: (options: ApplicationReadOptions) =>
            calls.read(
                "provider_status",
                { op: "provider_status", conversation_id },
                options,
            ),
        membership: Object.freeze({
            invite: (
                input: {
                    readonly identityId: string;
                    readonly kind: MemberKind;
                    readonly role: string;
                    readonly expiresAt: number;
                },
                expectedRevision: number,
                options: ApplicationMutationOptions,
            ) => {
                calls.check(
                    record(input) &&
                        identifier(input.identityId) &&
                        typeof input.kind === "string" &&
                        typeof input.role === "string" &&
                        natural(input.expiresAt),
                );
                return member(
                    {
                        action: "invite",
                        identity_id: input.identityId,
                        kind: input.kind,
                        role: input.role,
                        expires_at: input.expiresAt,
                    },
                    expectedRevision,
                    options,
                );
            },
            join: (
                invitationId: string,
                expectedRevision: number,
                options: ApplicationMutationOptions,
            ) => {
                calls.id(invitationId);
                return member(
                    { action: "join", invitation_id: invitationId },
                    expectedRevision,
                    options,
                );
            },
            decline: (
                invitationId: string,
                expectedRevision: number,
                options: ApplicationMutationOptions,
            ) => {
                calls.id(invitationId);
                return member(
                    { action: "decline", invitation_id: invitationId },
                    expectedRevision,
                    options,
                );
            },
            cancelInvitation: (
                invitationId: string,
                expectedRevision: number,
                options: ApplicationMutationOptions,
            ) => {
                calls.id(invitationId);
                return member(
                    {
                        action: "cancel_invitation",
                        invitation_id: invitationId,
                    },
                    expectedRevision,
                    options,
                );
            },
            leave: (
                expectedRevision: number,
                options: ApplicationMutationOptions,
            ) => member({ action: "leave" }, expectedRevision, options),
            shareHistory: (
                input: {
                    readonly resources: HistoryResources;
                    readonly participants: readonly string[];
                    readonly provenance: string;
                },
                expectedRevision: number,
                options: ApplicationMutationOptions,
            ) => {
                calls.check(
                    record(input) &&
                        Array.isArray(input.resources) &&
                        input.resources.every(record) &&
                        Array.isArray(input.participants) &&
                        input.participants.every(identifier) &&
                        typeof input.provenance === "string",
                );
                return member(
                    {
                        action: "share_history",
                        resources: input.resources.map((resource) => ({
                            kind: resource.kind,
                            id: resource.id,
                        })),
                        participants: [...input.participants],
                        provenance: input.provenance,
                    },
                    expectedRevision,
                    options,
                );
            },
            revokeHistoryShare: (
                sharingId: string,
                expectedRevision: number,
                options: ApplicationMutationOptions,
            ) => {
                calls.id(sharingId);
                return member(
                    { action: "revoke_history_share", sharing_id: sharingId },
                    expectedRevision,
                    options,
                );
            },
            snapshot: (options: ApplicationReadOptions) =>
                calls.read(
                    "membership_snapshot",
                    { op: "membership_snapshot", conversation_id },
                    options,
                ),
        }),
        /** The caller's own device has the message. Reading is `markRead`. */
        reportDelivered: (
            messageId: string,
            options: ApplicationMutationOptions,
        ) => {
            const request_id = calls.saved(options);
            calls.id(messageId);
            return calls.change(
                "receipt_acknowledged",
                {
                    op: "message_receipt",
                    request_id,
                    conversation_id,
                    message_id: messageId,
                    state: "delivered",
                },
                options,
            );
        },
        receiptPreferences: Object.freeze({
            get: (options: ApplicationReadOptions) =>
                calls.read(
                    "receipt_preferences",
                    { op: "receipt_preferences_get", conversation_id },
                    options,
                ),
            set: (
                input: { readonly delivery: boolean; readonly read: boolean },
                options: ApplicationMutationOptions,
            ) => {
                const request_id = calls.saved(options);
                calls.check(
                    record(input) &&
                        typeof input.delivery === "boolean" &&
                        typeof input.read === "boolean",
                );
                return calls.change(
                    "receipt_preferences",
                    {
                        op: "receipt_preferences_set",
                        request_id,
                        conversation_id,
                        delivery: input.delivery,
                        read: input.read,
                    },
                    options,
                );
            },
        }),
    });
}

/** `Session.observations`. */
export function applicationSessionObservations(
    carrier: ApplicationCarrier,
    conversation_id: string,
    session_id: string,
) {
    const calls = new Calls(carrier);
    return (query: ObservationQuery, options: ApplicationReadOptions) => {
        calls.check(record(query));
        return calls.read(
            "session_observations",
            { op: "session_observations", conversation_id, session_id, query },
            options,
        );
    };
}

/** `Participant.route`. */
export function applicationParticipantRoute(
    carrier: ApplicationCarrier,
    conversation_id: string,
    participant_id: string,
) {
    const calls = new Calls(carrier);
    return async (
        input: {
            readonly purpose: RoutePurpose;
            readonly direction: RouteDirection;
            readonly media: readonly RouteMedium[];
            readonly transports: readonly EndpointTransport[];
            readonly preferredDeviceId?: string;
            readonly failover: "none" | "other_available_device";
            readonly reachability?: "require_fresh" | "allow_unknown";
        },
        options: ApplicationReadOptions,
    ): Promise<ParticipantRoute> => {
        calls.check(
            record(input) &&
                typeof input.purpose === "string" &&
                typeof input.direction === "string" &&
                Array.isArray(input.media) &&
                Array.isArray(input.transports) &&
                typeof input.failover === "string" &&
                (input.reachability === undefined ||
                    typeof input.reachability === "string") &&
                (input.preferredDeviceId === undefined ||
                    identifier(input.preferredDeviceId)),
        );
        return calls.route(
            await carrier.operation(
                {
                    op: "participant_route",
                    request: {
                        conversation_id,
                        participant_id,
                        purpose: input.purpose,
                        direction: input.direction,
                        media: [...input.media],
                        transports: [...input.transports],
                        preferred_device_id: input.preferredDeviceId ?? null,
                        failover: input.failover,
                        ...(input.reachability === undefined
                            ? {}
                            : { reachability: input.reachability }),
                    },
                },
                false,
                options,
            ),
        );
    };
}
export type ApplicationClientFunctions = ReturnType<
    typeof applicationClientFunctions
>;
export type ApplicationConversationFunctions = ReturnType<
    typeof applicationConversationFunctions
>;

/** One page of `conversation.list`, as the acknowledgement carries it. */
export interface ConversationListPage {
    readonly conversations: readonly Record<string, unknown>[];
    readonly next_cursor: string | null;
}
/** `Client.conversations.list`: one signed `conversation.list` command for
 * one call, on the client's own connection. `read` sends one canonical read
 * and answers its replies, the acknowledgement last. */
export function canonicalConversationList<O>(
    fail: Pick<ApplicationCarrier, "invalid" | "protocol">,
    read: (
        envelope: Record<string, unknown>,
        options: O,
    ) => Promise<readonly { readonly value: unknown }[]>,
) {
    return async (
        query: {
            readonly filter: Record<string, unknown>;
            readonly cursor?: string;
            readonly limit?: number;
        },
        options: O,
    ): Promise<ConversationListPage> => {
        if (
            !record(query) ||
            Object.keys(query).some(
                (name) => !["filter", "cursor", "limit"].includes(name),
            ) ||
            !record(query.filter) ||
            (query.cursor !== undefined &&
                (typeof query.cursor !== "string" ||
                    !/^[A-Za-z0-9._~-]{1,2048}$/.test(query.cursor))) ||
            (query.limit !== undefined && !u32(query.limit))
        )
            fail.invalid();
        const replies = await read(
            {
                v: 2,
                id: globalThis.crypto.randomUUID(),
                ts: new Date().toISOString(),
                type: "conversation.list",
                payload: { ...query },
            },
            options,
        );
        const last = replies.at(-1)?.value;
        const payload = record(last) ? last.payload : undefined;
        const details = record(payload) ? payload.details : undefined;
        const page = record(details) ? details.page : undefined;
        if (
            !record(page) ||
            !Array.isArray(page.conversations) ||
            !page.conversations.every(record) ||
            !(page.next_cursor === null || typeof page.next_cursor === "string")
        )
            fail.protocol();
        return page as unknown as ConversationListPage;
    };
}
