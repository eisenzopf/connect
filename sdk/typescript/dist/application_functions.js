/** The named functions of the application HTTP operations, for the current
 * clients. One call is one request. Nothing here retries, stores, pages or
 * waits; the server's refusal reaches the caller through the carrier. */
import { ConnectError } from "./errors.js";
import { decodeResponse } from "./protocol.js";
import { TASK_PROFILE } from "./tasks.js";
import { identifier } from "./uctp_wire.js";
const natural = (value) => Number.isSafeInteger(value) && Number(value) >= 0;
// The server's own type for list limits, waits and lifetimes.
const u32 = (value) => natural(value) && value <= 4294967295;
const positive = (value, maximum) => natural(value) && value >= 1 && value <= maximum;
const bytes = (value, maximum) => value instanceof Uint8Array &&
    value.byteLength > 0 &&
    value.byteLength <= maximum;
const record = (value) => !!value && typeof value === "object" && !Array.isArray(value);
/** Standard padded base64 for the JSON forms of file data. */
export function applicationBase64(data) {
    let text = "";
    for (let at = 0; at < data.byteLength; at += 0x8000)
        text += String.fromCharCode(...data.subarray(at, at + 0x8000));
    return btoa(text);
}
class Calls {
    carrier;
    constructor(carrier) {
        this.carrier = carrier;
    }
    check(condition) {
        if (!condition)
            this.carrier.invalid();
    }
    id(...values) {
        for (const value of values)
            this.check(identifier(value));
    }
    /** The caller's saved id of a changing call. */
    saved(options) {
        this.check(record(options) &&
            identifier(options.operationId) &&
            options.extensions === undefined);
        return options.operationId;
    }
    decode(kind, value) {
        try {
            return decodeResponse({ profile: "connect-control/1", result: { Ok: value } }, kind).data;
        }
        catch (error) {
            if (error instanceof ConnectError)
                return this.carrier.protocol();
            throw error;
        }
    }
    async read(kind, body, options) {
        return this.decode(kind, await this.carrier.operation(body, false, options));
    }
    async change(kind, body, options) {
        return this.decode(kind, await this.carrier.operation(body, true, options));
    }
    download(address, options) {
        return this.carrier.download(address, options);
    }
    async upload(address, options) {
        return this.decode("artifact", await this.carrier.upload(address, options));
    }
    route(value) {
        if (!record(value) ||
            value.kind !== "participant_route" ||
            !record(value.data))
            return this.carrier.protocol();
        const data = value.data;
        if (!identifier(data.conversation_id) ||
            !identifier(data.participant_id) ||
            !natural(data.conversation_revision) ||
            !natural(data.membership_epoch) ||
            typeof data.reason !== "string" ||
            !(data.selected === null || record(data.selected)) ||
            !Array.isArray(data.candidates) ||
            !data.candidates.every(record))
            return this.carrier.protocol();
        return data;
    }
    get raw() {
        return this.carrier;
    }
}
const link = (calls, value) => calls.check(record(value) &&
    identifier(value.conversation_id) &&
    identifier(value.artifact_id) &&
    typeof value.path === "string" &&
    value.path.length > 0 &&
    value.path.length <= 8192);
/** Functions of the client itself. */
export function applicationClientFunctions(carrier) {
    const calls = new Calls(carrier);
    return Object.freeze({
        availability: Object.freeze({
            set: (input, options) => {
                const request_id = calls.saved(options);
                calls.check(record(input) &&
                    typeof input.state === "string" &&
                    (input.preferredRoute === undefined ||
                        typeof input.preferredRoute === "string") &&
                    natural(input.expiresAt));
                return calls.change("availability", {
                    op: "availability_set",
                    request_id,
                    state: input.state,
                    preferred_route: input.preferredRoute ?? null,
                    expires_at: input.expiresAt,
                }, options);
            },
            get: (identityId, options) => {
                calls.id(identityId);
                return calls.read("availability", { op: "availability_get", identity_id: identityId }, options);
            },
        }),
        contacts: Object.freeze({
            startPairing: (peerIdentityId, expiresAt, options) => {
                const request_id = calls.saved(options);
                calls.id(peerIdentityId);
                calls.check(natural(expiresAt));
                return calls.change("contact_pairing", {
                    op: "contact_pairing_start",
                    request_id,
                    peer_identity_id: peerIdentityId,
                    expires_at: expiresAt,
                }, options);
            },
            completePairing: (pairingId, challenge, options) => {
                const request_id = calls.saved(options);
                calls.id(pairingId);
                calls.check(typeof challenge === "string" && !!challenge);
                return calls.change("contact_pairing", {
                    op: "contact_pairing_complete",
                    request_id,
                    pairing_id: pairingId,
                    challenge,
                }, options);
            },
            revokePairing: (pairingId, options) => {
                const request_id = calls.saved(options);
                calls.id(pairingId);
                return calls.change("contact_pairing", {
                    op: "contact_pairing_revoke",
                    request_id,
                    pairing_id: pairingId,
                }, options);
            },
            state: (peerIdentityId, options) => {
                calls.id(peerIdentityId);
                return calls.read("contact", { op: "contact_state", peer_identity_id: peerIdentityId }, options);
            },
        }),
        inbox: Object.freeze({
            /** One request. The server holds the wait; nothing loops here. */
            read: (input, options) => {
                calls.check(record(input) &&
                    (input.cursor === undefined ||
                        typeof input.cursor === "string") &&
                    u32(input.limit) &&
                    u32(input.waitMs));
                return calls.read("inbox", {
                    op: "inbox",
                    cursor: input.cursor ?? null,
                    limit: input.limit,
                    wait_ms: input.waitMs,
                }, options);
            },
        }),
        tasks: Object.freeze({
            /** One connect-task/1 command. It carries its own request id. */
            command: async (command, options) => {
                calls.check(record(command) && typeof command.action === "string");
                // A command with a request id of its own changes something.
                return calls.decode("task", await carrier.operation({
                    op: "task",
                    request: { task_profile: TASK_PROFILE, command },
                }, typeof command
                    .request_id === "string", options));
            },
        }),
        resolve: (address, options) => {
            calls.check(typeof address === "string" && !!address);
            return calls.read("identity", { op: "resolve", address }, options);
        },
        /** What another address can do. Not `capabilities` of this package. */
        capabilitiesOf: (address, conversationId, options) => {
            calls.check(typeof address === "string" && !!address);
            if (conversationId !== undefined)
                calls.id(conversationId);
            return calls.read("capabilities", {
                op: "capabilities",
                address,
                conversation_id: conversationId ?? null,
            }, options);
        },
        browserBinding: (input, options) => {
            calls.check(record(input) &&
                (input.conversationId === undefined) ===
                    (input.sessionId === undefined));
            if (input.conversationId !== undefined)
                calls.id(input.conversationId, input.sessionId);
            return calls.read("browser_binding", {
                op: "browser_binding",
                ...(input.conversationId === undefined
                    ? {}
                    : {
                        conversation_id: input.conversationId,
                        session_id: input.sessionId,
                    }),
            }, options);
        },
        health: (options) => calls.read("health", { op: "health" }, options),
        /** Invitations to Conversations. Not the live Session invitations. */
        membershipInvitations: (input, options) => {
            calls.check(record(input) &&
                (input.after === undefined ||
                    typeof input.after === "string") &&
                // The server gives at most 100 invitations for one call.
                positive(input.limit, 100));
            return calls.read("membership_invitations", {
                op: "membership_invitations",
                after: input.after ?? null,
                limit: input.limit,
            }, options);
        },
    });
}
/** Functions of one Conversation. */
export function applicationConversationFunctions(carrier, conversation_id) {
    const calls = new Calls(carrier);
    const member = (change, expectedRevision, options) => {
        const operation_id = calls.saved(options);
        calls.check(natural(expectedRevision));
        return calls.change("membership", {
            op: "membership",
            request: {
                operation_id,
                conversation_id,
                expected_revision: expectedRevision,
                change,
            },
        }, options);
    };
    const release = (value) => calls.check(record(value) && typeof value.attestation === "string");
    return Object.freeze({
        files: Object.freeze({
            begin: (input, options) => {
                const request_id = calls.saved(options);
                calls.check(record(input) &&
                    typeof input.name === "string" &&
                    typeof input.mediaType === "string" &&
                    natural(input.size) &&
                    typeof input.sha256 === "string" &&
                    (input.to === "all" ||
                        (Array.isArray(input.to) &&
                            input.to.every(identifier))) &&
                    (input.expiresAt === undefined ||
                        natural(input.expiresAt)));
                return calls.change("artifact", {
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
                }, options);
            },
            /** At most 32 KiB for one call; the JSON form carries base64. */
            append: (fileId, offset, data, options) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                calls.check(natural(offset) && bytes(data, 1024 * 1024));
                return calls.change("artifact", {
                    op: "artifact_append",
                    request_id,
                    conversation_id,
                    artifact_id: fileId,
                    offset,
                    data: applicationBase64(data),
                }, options);
            },
            finish: (fileId, options) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                return calls.change("artifact", {
                    op: "artifact_finish",
                    request_id,
                    conversation_id,
                    artifact_id: fileId,
                }, options);
            },
            delete: (fileId, options) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                return calls.change("artifact", {
                    op: "artifact_delete",
                    request_id,
                    conversation_id,
                    artifact_id: fileId,
                }, options);
            },
            read: (fileId, offset, limit, options) => {
                calls.id(fileId);
                calls.check(natural(offset) && positive(limit, 1024 * 1024));
                return calls.read("artifact_chunk", {
                    op: "artifact_get",
                    conversation_id,
                    artifact_id: fileId,
                    offset,
                    limit,
                }, options);
            },
            inspect: (fileId, options) => {
                calls.id(fileId);
                return calls.read("artifact", {
                    op: "artifact_inspect",
                    conversation_id,
                    artifact_id: fileId,
                }, options);
            },
            issueUploadLink: (fileId, expiresIn, options) => {
                calls.id(fileId);
                calls.check(u32(expiresIn));
                return calls.read("artifact_link", {
                    op: "artifact_upload_link",
                    conversation_id,
                    artifact_id: fileId,
                    expires_in: expiresIn,
                }, options);
            },
            issueDownloadLink: (fileId, messageId, expiresIn, options) => {
                calls.id(fileId, messageId);
                calls.check(u32(expiresIn));
                return calls.read("artifact_link", {
                    op: "artifact_download_link",
                    conversation_id,
                    artifact_id: fileId,
                    message_id: messageId,
                    expires_in: expiresIn,
                }, options);
            },
            /** The link is a secret. It is sent and never kept or printed. */
            readByLink: (fileId, link, offset, limit, options) => {
                calls.id(fileId);
                calls.check(typeof link === "string" &&
                    !!link &&
                    natural(offset) &&
                    positive(limit, 1024 * 1024));
                return calls.read("artifact_chunk", {
                    op: "artifact_link_get",
                    conversation_id,
                    artifact_id: fileId,
                    link,
                    offset,
                    limit,
                }, options);
            },
            appendByLink: (fileId, link, offset, data, options) => {
                const request_id = calls.saved(options);
                calls.id(fileId);
                calls.check(typeof link === "string" &&
                    !!link &&
                    natural(offset) &&
                    bytes(data, 1024 * 1024));
                return calls.change("artifact", {
                    op: "artifact_link_append",
                    request_id,
                    conversation_id,
                    artifact_id: fileId,
                    link,
                    offset,
                    data: applicationBase64(data),
                }, options);
            },
            /** Raw bytes on the byte route, at most 1 MiB for one call. */
            download: (fileId, offset, limit, options) => {
                calls.id(fileId);
                calls.check(natural(offset) && positive(limit, 1024 * 1024));
                return calls.download({ conversationId: conversation_id, fileId, offset, limit }, options);
            },
            upload: (fileId, offset, data, options) => {
                const requestId = calls.saved(options);
                calls.id(fileId);
                calls.check(natural(offset) && bytes(data, 1024 * 1024));
                return calls.upload({
                    conversationId: conversation_id,
                    fileId,
                    offset,
                    data,
                    requestId,
                }, options);
            },
            downloadByLink: (value, offset, limit, options) => {
                link(calls, value);
                calls.check(value.conversation_id === conversation_id &&
                    natural(offset) &&
                    positive(limit, 1024 * 1024));
                return calls.download({
                    conversationId: conversation_id,
                    fileId: value.artifact_id,
                    link: value,
                    offset,
                    limit,
                }, options);
            },
            uploadByLink: (value, offset, data, options) => {
                const requestId = calls.saved(options);
                link(calls, value);
                calls.check(value.conversation_id === conversation_id &&
                    natural(offset) &&
                    bytes(data, 1024 * 1024));
                return calls.upload({
                    conversationId: conversation_id,
                    fileId: value.artifact_id,
                    link: value,
                    offset,
                    data,
                    requestId,
                }, options);
            },
        }),
        context: Object.freeze({
            deliveries: (input, options) => {
                calls.check(record(input) &&
                    (input.before === undefined ||
                        typeof input.before === "string") &&
                    u32(input.limit));
                return calls.read("context_deliveries", {
                    op: "context_deliveries",
                    conversation_id,
                    before: input.before ?? null,
                    limit: input.limit,
                }, options);
            },
            view: (limit, options) => {
                calls.check(u32(limit));
                return calls.read("context_view", { op: "context_view", conversation_id, limit }, options);
            },
        }),
        calls: Object.freeze({
            status: (callId, options) => {
                calls.id(callId);
                return calls.read("call", { op: "call_status", conversation_id, call_id: callId }, options);
            },
            release: (callId, statement, options) => {
                const request_id = calls.saved(options);
                calls.id(callId);
                release(statement);
                return calls.change("call", {
                    op: "call_release",
                    request_id,
                    conversation_id,
                    call_id: callId,
                    release: statement,
                }, options);
            },
        }),
        phoneLegs: Object.freeze({
            status: (sipLegId, options) => {
                calls.id(sipLegId);
                return calls.read("sip_leg", { op: "sip_status", conversation_id, sip_leg_id: sipLegId }, options);
            },
            release: (sipLegId, statement, options) => {
                const request_id = calls.saved(options);
                calls.id(sipLegId);
                release(statement);
                return calls.change("sip_leg", {
                    op: "sip_release",
                    request_id,
                    conversation_id,
                    sip_leg_id: sipLegId,
                    release: statement,
                }, options);
            },
        }),
        providerStatus: (options) => calls.read("provider_status", { op: "provider_status", conversation_id }, options),
        membership: Object.freeze({
            invite: (input, expectedRevision, options) => {
                calls.check(record(input) &&
                    identifier(input.identityId) &&
                    typeof input.kind === "string" &&
                    typeof input.role === "string" &&
                    natural(input.expiresAt));
                return member({
                    action: "invite",
                    identity_id: input.identityId,
                    kind: input.kind,
                    role: input.role,
                    expires_at: input.expiresAt,
                }, expectedRevision, options);
            },
            join: (invitationId, expectedRevision, options) => {
                calls.id(invitationId);
                return member({ action: "join", invitation_id: invitationId }, expectedRevision, options);
            },
            decline: (invitationId, expectedRevision, options) => {
                calls.id(invitationId);
                return member({ action: "decline", invitation_id: invitationId }, expectedRevision, options);
            },
            cancelInvitation: (invitationId, expectedRevision, options) => {
                calls.id(invitationId);
                return member({
                    action: "cancel_invitation",
                    invitation_id: invitationId,
                }, expectedRevision, options);
            },
            leave: (expectedRevision, options) => member({ action: "leave" }, expectedRevision, options),
            shareHistory: (input, expectedRevision, options) => {
                calls.check(record(input) &&
                    Array.isArray(input.resources) &&
                    input.resources.every(record) &&
                    Array.isArray(input.participants) &&
                    input.participants.every(identifier) &&
                    typeof input.provenance === "string");
                return member({
                    action: "share_history",
                    resources: input.resources.map((resource) => ({
                        kind: resource.kind,
                        id: resource.id,
                    })),
                    participants: [...input.participants],
                    provenance: input.provenance,
                }, expectedRevision, options);
            },
            revokeHistoryShare: (sharingId, expectedRevision, options) => {
                calls.id(sharingId);
                return member({ action: "revoke_history_share", sharing_id: sharingId }, expectedRevision, options);
            },
            snapshot: (options) => calls.read("membership_snapshot", { op: "membership_snapshot", conversation_id }, options),
        }),
        /** The caller's own device has the message. Reading is `markRead`. */
        reportDelivered: (messageId, options) => {
            const request_id = calls.saved(options);
            calls.id(messageId);
            return calls.change("receipt_acknowledged", {
                op: "message_receipt",
                request_id,
                conversation_id,
                message_id: messageId,
                state: "delivered",
            }, options);
        },
        receiptPreferences: Object.freeze({
            get: (options) => calls.read("receipt_preferences", { op: "receipt_preferences_get", conversation_id }, options),
            set: (input, options) => {
                const request_id = calls.saved(options);
                calls.check(record(input) &&
                    typeof input.delivery === "boolean" &&
                    typeof input.read === "boolean");
                return calls.change("receipt_preferences", {
                    op: "receipt_preferences_set",
                    request_id,
                    conversation_id,
                    delivery: input.delivery,
                    read: input.read,
                }, options);
            },
        }),
    });
}
/** `Session.observations`. */
export function applicationSessionObservations(carrier, conversation_id, session_id) {
    const calls = new Calls(carrier);
    return (query, options) => {
        calls.check(record(query));
        return calls.read("session_observations", { op: "session_observations", conversation_id, session_id, query }, options);
    };
}
/** `Participant.route`. */
export function applicationParticipantRoute(carrier, conversation_id, participant_id) {
    const calls = new Calls(carrier);
    return async (input, options) => {
        calls.check(record(input) &&
            typeof input.purpose === "string" &&
            typeof input.direction === "string" &&
            Array.isArray(input.media) &&
            Array.isArray(input.transports) &&
            typeof input.failover === "string" &&
            (input.reachability === undefined ||
                typeof input.reachability === "string") &&
            (input.preferredDeviceId === undefined ||
                identifier(input.preferredDeviceId)));
        return calls.route(await carrier.operation({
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
        }, false, options));
    };
}
/** `Client.conversations.list`: one signed `conversation.list` command for
 * one call, on the client's own connection. `read` sends one canonical read
 * and answers its replies, the acknowledgement last. */
export function canonicalConversationList(fail, read) {
    return async (query, options) => {
        if (!record(query) ||
            Object.keys(query).some((name) => !["filter", "cursor", "limit"].includes(name)) ||
            !record(query.filter) ||
            (query.cursor !== undefined &&
                (typeof query.cursor !== "string" ||
                    !/^[A-Za-z0-9._~-]{1,2048}$/.test(query.cursor))) ||
            (query.limit !== undefined && !u32(query.limit)))
            fail.invalid();
        const replies = await read({
            v: 2,
            id: globalThis.crypto.randomUUID(),
            ts: new Date().toISOString(),
            type: "conversation.list",
            payload: { ...query },
        }, options);
        const last = replies.at(-1)?.value;
        const payload = record(last) ? last.payload : undefined;
        const details = record(payload) ? payload.details : undefined;
        const page = record(details) ? details.page : undefined;
        if (!record(page) ||
            !Array.isArray(page.conversations) ||
            !page.conversations.every(record) ||
            !(page.next_cursor === null || typeof page.next_cursor === "string"))
            fail.protocol();
        return page;
    };
}
