/** Only the Session policy receipt creates this observation. It grants no media IO. */
import type { OperationId, SdkRevision, SessionId } from "./sdk_identity.js";
import { jsonObject, type Json } from "./uctp_json.js";
import { identifier } from "./uctp_wire.js";

export const codecCommand = "session.codec-reconcile";
export interface CodecContinuation {
    readonly kind: "codec-reconciliation";
    readonly record_id: string;
    readonly policy_operation_id: string;
    readonly policy_revision: number;
}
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
] as const;
export type SdkCodecReconciliationCounts = Readonly<
    Record<(typeof names)[number], number>
>;
export interface SdkCodecReconciliationOutcome {
    readonly sessionId: SessionId;
    readonly policyOperationId: OperationId;
    readonly policyRevision: SdkRevision<"topology">;
    readonly counts: SdkCodecReconciliationCounts;
}

export function codecContext(
    value: Json | undefined,
    operation: string,
    bad: () => never,
): CodecContinuation {
    if (
        !jsonObject(value) ||
        Object.keys(value).length !== 4 ||
        value.kind !== "codec-reconciliation" ||
        !identifier(value.record_id) ||
        !identifier(value.policy_operation_id) ||
        value.policy_operation_id === operation ||
        !Number.isSafeInteger(value.policy_revision) ||
        Number(value.policy_revision) < 1
    )
        return bad();
    return value as unknown as CodecContinuation;
}

export function codecOutcome(
    value: Json,
    sessionId: string | undefined,
    context: CodecContinuation,
    bad: () => never,
): SdkCodecReconciliationOutcome {
    if (
        !jsonObject(value) ||
        Object.keys(value).length !== 4 ||
        !identifier(sessionId) ||
        value.session_id !== sessionId ||
        value.policy_operation_id !== context.policy_operation_id ||
        value.policy_revision !== context.policy_revision ||
        !jsonObject(value.counts)
    )
        return bad();
    const counts = value.counts;
    if (
        Object.keys(counts).length !== names.length ||
        names.some(
            (k) =>
                !Number.isSafeInteger(counts[k]) ||
                Number(counts[k]) < 0 ||
                Number(counts[k]) > 512,
        ) ||
        Number(counts.targets) < 1 ||
        counts.queued !== 0 ||
        counts.preparing !== 0 ||
        counts.unknown !== 0 ||
        names.slice(1).reduce((n, k) => n + Number(counts[k]), 0) !==
            counts.targets
    )
        return bad();
    return Object.freeze({
        sessionId: sessionId as SessionId,
        policyOperationId: context.policy_operation_id as OperationId,
        policyRevision: context.policy_revision as SdkRevision<"topology">,
        counts: Object.freeze({ ...counts }) as SdkCodecReconciliationCounts,
    });
}
