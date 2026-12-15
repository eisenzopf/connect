import { jsonObject } from "./uctp_json.js";
import { identifier } from "./uctp_wire.js";
export const codecCommand = "session.codec-reconcile";
const names = [
    "targets",
    "queued",
    "preparing",
    "updated",
    "unchanged",
    "refused",
    "unavailable",
    "cancelled",
    "superseded",
    "unknown",
];
export function codecContext(value, operation, bad) {
    if (!jsonObject(value) ||
        Object.keys(value).length !== 4 ||
        value.kind !== "codec-reconciliation" ||
        !identifier(value.record_id) ||
        !identifier(value.policy_operation_id) ||
        value.policy_operation_id === operation ||
        !Number.isSafeInteger(value.policy_revision) ||
        Number(value.policy_revision) < 1)
        return bad();
    return value;
}
export function codecOutcome(value, sessionId, context, bad) {
    if (!jsonObject(value) ||
        Object.keys(value).length !== 4 ||
        !identifier(sessionId) ||
        value.session_id !== sessionId ||
        value.policy_operation_id !== context.policy_operation_id ||
        value.policy_revision !== context.policy_revision ||
        !jsonObject(value.counts))
        return bad();
    const counts = value.counts;
    if (Object.keys(counts).length !== names.length ||
        names.some((k) => !Number.isSafeInteger(counts[k]) ||
            Number(counts[k]) < 0 ||
            Number(counts[k]) > 512) ||
        Number(counts.targets) < 1 ||
        counts.queued !== 0 ||
        counts.preparing !== 0 ||
        counts.unknown !== 0 ||
        names.slice(1).reduce((n, k) => n + Number(counts[k]), 0) !==
            counts.targets)
        return bad();
    return Object.freeze({
        sessionId: sessionId,
        policyOperationId: context.policy_operation_id,
        policyRevision: context.policy_revision,
        counts: Object.freeze({ ...counts }),
    });
}
