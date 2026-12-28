// Preserve useful terminal operation evidence without copying identifiers,
// response bodies, provider messages or the original operation reference.
const states = new Set(["accepted", "preparing", "ready", "committing", "completed", "failed", "cancelled", "unknown", "interrupted"]);
const codes = new Set(["authority-busy", "forbidden", "unavailable", "storage", "storage-error", "storage_error", "conflict",
    "operation_conflict", "deadline", "timeout", "not-ready", "not_ready", "unsupported", "unsupported_feature",
    "invalid-request", "invalid_request", "payload-too-large", "request_too_large", "cancelled", "native-target-stopped",
    // What the server records for a device move that ended without a switch.
    "expired", "refused", "invalid", "provider-failed", "credential-revoked", "uncertain", "target-lost",
    "not-published", "interrupted", "capacity-exceeded", "authority-unavailable", "storage-unavailable"]);
// The reasons of a public protocol problem: PROBLEMS in connect-protocol, canonical_http.rs.
export const reasons = new Set([
    "authentication_failed", "authority_unavailable", "capacity_exceeded", "conversation_closed",
    "deadline_exceeded", "forbidden", "incompatible_capabilities", "internal_error", "invalid_request",
    "operation_cancelled", "operation_conflict", "operation_gone", "operation_pending", "reconciliation_required",
    "record_delivery_unavailable", "record_view_changed", "request_too_large", "resource_closed", "resource_expired",
    "resource_not_found", "resync_required", "revision_conflict", "session_unavailable", "storage_unavailable",
    "temporarily_unavailable", "unsupported_feature", "upstream_failed",
]);
/** The protocol problem of a refusal: its code and a known reason. A reason
 * that is not on the list is only marked as such, because it may be free text. */
export function refusalProblem(error) {
    if (!error?.problem) return null;
    const { code, reason } = error.problem, result = { code: Number.isSafeInteger(code) ? code : null, reason: null };
    if (reasons.has(reason)) result.reason = reason;
    else if (reason !== undefined && reason !== null) result.reason_unrecognized = true;
    return result;
}
export function operationFailure(error) {
    const result = {};
    if (Number.isSafeInteger(error?.problem?.code) && error.problem.code >= 100 && error.problem.code <= 599)
        result.protocol_problem_code = error.problem.code;
    const snapshot = error?.observation;
    if (snapshot && states.has(snapshot.state) && Number.isSafeInteger(snapshot.revision) && snapshot.revision >= 0) {
        result.original_recorded_observation = { state: snapshot.state, revision: snapshot.revision };
        if (snapshot.problem && typeof snapshot.problem.code === "string") {
            if (codes.has(snapshot.problem.code)) result.original_recorded_observation.problem_code = snapshot.problem.code;
            else result.original_recorded_observation.problem_code_unrecognized = true;
        }
    }
    return result;
}
