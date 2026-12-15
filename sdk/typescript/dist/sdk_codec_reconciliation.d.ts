/** Only the Session policy receipt creates this observation. It grants no media IO. */
import type { OperationId, SdkRevision, SessionId } from "./sdk_identity.js";
import { type Json } from "./uctp_json.js";
export declare const codecCommand = "session.codec-reconcile";
export interface CodecContinuation {
    readonly kind: "codec-reconciliation";
    readonly record_id: string;
    readonly policy_operation_id: string;
    readonly policy_revision: number;
}
declare const names: readonly ["targets", "queued", "preparing", "updated", "unchanged", "refused", "unavailable", "cancelled", "superseded", "unknown"];
export type SdkCodecReconciliationCounts = Readonly<Record<(typeof names)[number], number>>;
export interface SdkCodecReconciliationOutcome {
    readonly sessionId: SessionId;
    readonly policyOperationId: OperationId;
    readonly policyRevision: SdkRevision<"topology">;
    readonly counts: SdkCodecReconciliationCounts;
}
export declare function codecContext(value: Json | undefined, operation: string, bad: () => never): CodecContinuation;
export declare function codecOutcome(value: Json, sessionId: string | undefined, context: CodecContinuation, bad: () => never): SdkCodecReconciliationOutcome;
export {};
