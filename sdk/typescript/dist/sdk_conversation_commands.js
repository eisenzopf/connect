import { canonicalTimestamp } from "./uctp_datetime.js";
import { jsonObject } from "./uctp_json.js";
import { identifier } from "./uctp_wire.js";
function cursor(value) {
    return (typeof value === "string" &&
        value.length > 0 &&
        value.length <= 2048 &&
        !/[^A-Za-z0-9._~-]/.test(value));
}
function options(value, fields) {
    return (!!value &&
        typeof value === "object" &&
        !Array.isArray(value) &&
        Object.keys(value).every((name) => fields.includes(name)));
}
function validReason(value) {
    return (typeof value === "string" &&
        new TextEncoder().encode(value).length <= 512 &&
        !/[\u0000-\u001f\u007f-\u009f\ud800-\udfff]/u.test(value));
}
export function closeInput(input, bad) {
    if (!options(input, ["reasonCode", "reason", "expectedRevision"]))
        return bad();
    const { reasonCode, reason, expectedRevision } = input;
    if ((reasonCode !== undefined &&
        (!Number.isInteger(reasonCode) ||
            reasonCode < 0 ||
            reasonCode > 65535)) ||
        (reason !== undefined && !validReason(reason)) ||
        (expectedRevision !== undefined &&
            (!Number.isSafeInteger(expectedRevision) ||
                expectedRevision < 0 ||
                expectedRevision >= Number.MAX_SAFE_INTEGER)))
        return bad();
    return {
        ...(reasonCode === undefined ? {} : { reason_code: reasonCode }),
        ...(reason === undefined ? {} : { reason }),
        ...(expectedRevision === undefined
            ? {}
            : { expected_revision: expectedRevision }),
    };
}
export function historyInput(query, bad) {
    if (!options(query, [
        "since",
        "until",
        "sinceMsgId",
        "limit",
        "cursor",
        "includeAttachments",
    ]))
        return bad();
    const { since, until, sinceMsgId, limit, cursor: after, includeAttachments = false, } = query;
    if ((since !== undefined && !Number.isFinite(canonicalTimestamp(since))) ||
        (until !== undefined && !Number.isFinite(canonicalTimestamp(until))) ||
        canonicalTimestamp(since) > canonicalTimestamp(until) ||
        (sinceMsgId !== undefined && !identifier(sinceMsgId)) ||
        (limit !== undefined &&
            (!Number.isInteger(limit) || limit <= 0 || limit >= 128)) ||
        (after !== undefined && !cursor(after)) ||
        typeof includeAttachments !== "boolean")
        return bad();
    return {
        ...(since === undefined ? {} : { since }),
        ...(until === undefined ? {} : { until }),
        ...(sinceMsgId === undefined ? {} : { since_msg_id: sinceMsgId }),
        ...(limit === undefined ? {} : { limit }),
        ...(after === undefined ? {} : { cursor: after }),
        include_attachments: includeAttachments,
    };
}
export function reportInput(messageId, readAt, bad) {
    if (!identifier(messageId) || !Number.isFinite(canonicalTimestamp(readAt)))
        return bad();
    return { msg_id: messageId, read_at: readAt };
}
export function historyPage(value, query, bad) {
    if (!jsonObject(value) ||
        Object.keys(value).length !== 2 ||
        !Array.isArray(value.messages) ||
        value.messages.length > Number(query.limit ?? 100) ||
        (value.nextCursor !== null &&
            (!cursor(value.nextCursor) || value.nextCursor === query.cursor)))
        return bad();
    const ids = new Set();
    const messages = value.messages.map((payload) => {
        if (!jsonObject(payload) ||
            !identifier(payload.msg_id) ||
            ids.has(payload.msg_id) ||
            !identifier(payload.from) ||
            !Array.isArray(payload.to) ||
            !payload.to.length ||
            !payload.to.every(identifier) ||
            new Set(payload.to).size !== payload.to.length ||
            typeof payload.content_type !== "string" ||
            typeof payload.body !== "string")
            return bad();
        ids.add(payload.msg_id);
        return {
            messageId: payload.msg_id,
            sender: payload.from,
            recipients: {
                first: payload.to[0],
                rest: payload.to.slice(1),
            },
            payload,
        };
    });
    return { messages, nextCursor: value.nextCursor };
}
export function reportResult(value, cid, bad) {
    if (!jsonObject(value) ||
        Object.keys(value).length !== 5 ||
        value.conversationId !== cid ||
        !identifier(value.messageId) ||
        !identifier(value.participantId) ||
        !Number.isSafeInteger(value.membershipEpoch) ||
        Number(value.membershipEpoch) < 1 ||
        (value.recorded !== null &&
            value.recorded !== "read" &&
            value.recorded !== "delivered"))
        return bad();
    return Object.freeze({
        conversationId: cid,
        messageId: value.messageId,
        participantId: value.participantId,
        membershipEpoch: value.membershipEpoch,
        recorded: value.recorded,
    });
}
export function sameReport(a, b) {
    return (a.conversationId === b.conversationId &&
        a.messageId === b.messageId &&
        a.participantId === b.participantId &&
        a.membershipEpoch === b.membershipEpoch &&
        a.recorded === b.recorded);
}
export function reportOutcome(value, cid, bad) {
    if (!jsonObject(value) ||
        value.kind !== "receipt_acknowledged" ||
        !jsonObject(value.data))
        return bad();
    const { conversation_id, message_id, participant_id, membership_epoch, recorded, } = value.data;
    return reportResult({
        conversationId: conversation_id,
        messageId: message_id,
        participantId: participant_id,
        membershipEpoch: membership_epoch,
        recorded,
    }, cid, bad);
}
export function closedConversation(value, cid, op, tenant, bad) {
    if (!jsonObject(value) ||
        value.id !== cid ||
        value.tenant_id !== tenant ||
        value.closed !== true ||
        !Number.isSafeInteger(value.closed_at) ||
        !Number.isSafeInteger(value.reason_code) ||
        Number(value.reason_code) < 0 ||
        Number(value.reason_code) > 65535 ||
        !validReason(value.reason) ||
        !jsonObject(value.receipt))
        return bad();
    const receipt = value.receipt;
    if (receipt.operation_id !== op ||
        receipt.conversation_id !== cid ||
        receipt.state !== "completed" ||
        receipt.completion_boundary !== "local-mutation" ||
        !jsonObject(receipt.status_reference) ||
        receipt.status_reference.action !== "get" ||
        receipt.status_reference.operation_id !== op)
        return bad();
    return value;
}
export function verifyReplies(frames, cid, op, bad) {
    if (frames.at(-1)?.type !== "ack" ||
        frames.some((frame) => frame.cid !== cid ||
            frame.sid !== undefined ||
            frame.connid !== undefined ||
            frame.operation_id !== op))
        return bad();
    return frames.at(-1).payload;
}
export function verifyMutation(frames, cid, op, tenant, command, request, bad) {
    const details = verifyReplies(frames, cid, op, bad).details;
    if (frames.length !== 2 || !jsonObject(details))
        return bad();
    const [{ type, payload }] = frames;
    if (command === "conversation.close") {
        const room = closedConversation(details.conversation, cid, op, tenant, bad);
        if (type !== "conversation.closed" ||
            details.reply_complete !== true ||
            (request.reason_code !== undefined &&
                request.reason_code !== room.reason_code) ||
            (request.reason !== undefined && request.reason !== room.reason) ||
            payload.reason_code !== room.reason_code ||
            payload.reason !== room.reason ||
            typeof payload.closed_at !== "string" ||
            /\.\d*[1-9]/.test(payload.closed_at) ||
            canonicalTimestamp(payload.closed_at) !==
                Number(room.closed_at) * 1000)
            return bad();
        const { reason_code, reason, closed_at } = room;
        return (value, fail) => {
            if (!jsonObject(value) || value.kind !== "conversation")
                return fail();
            const saved = closedConversation(value.data, cid, op, tenant, fail);
            if (saved.reason_code !== reason_code ||
                saved.reason !== reason ||
                saved.closed_at !== closed_at)
                fail();
        };
    }
    const messageId = request.msg_id;
    if (type !== "operation.updated" ||
        payload.operation_id !== op ||
        payload.state !== "completed" ||
        payload.problem != null ||
        !Number.isSafeInteger(payload.revision) ||
        Number(payload.revision) < 0 ||
        (payload.command_type !== undefined &&
            payload.command_type !== "message_receipt"))
        return bad();
    const receipt = reportOutcome(payload.result, cid, bad);
    if (receipt.messageId !== messageId ||
        details.message_id !== messageId ||
        details.participant_id !== receipt.participantId ||
        details.membership_epoch !== receipt.membershipEpoch ||
        details.recorded !== receipt.recorded)
        return bad();
    return (value, fail) => {
        if (!sameReport(receipt, reportOutcome(value, cid, fail)))
            fail();
    };
}
