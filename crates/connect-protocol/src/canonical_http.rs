//! HTTP carries the current canonical envelopes without a second command dialect.
use serde::{Deserialize, Serialize};
pub const PROFILE: &str = "connect/2";
pub const MAX_REQUEST_BYTES: usize = 65_536;
pub const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_REPLY_ENVELOPES: usize = 128;

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Problem {
    pub code: u16,
    pub category: String,
    pub reason: String,
}
/// One table for both directions: the public problem of each server error
/// code, and (first match) the server code that a public problem came from.
/// Codes absent here answer 500 internal/internal_error.
/// Columns: server code, status, category, reason.
pub const PROBLEMS: &[(&str, u16, &str, &str)] = &[
    ("unauthorized", 401, "auth", "authentication_failed"),
    ("forbidden", 403, "auth", "forbidden"),
    ("not-recipient", 403, "auth", "forbidden"),
    ("forbidden-for-assurance-level", 403, "auth", "forbidden"),
    ("private-context-required", 403, "auth", "forbidden"),
    ("provider-origin-denied", 403, "auth", "forbidden"),
    ("not-found", 404, "state", "resource_not_found"),
    ("gone", 410, "state", "operation_gone"),
    ("reply-consumed", 410, "state", "operation_gone"),
    (
        "incompatible-capabilities",
        488,
        "media",
        "incompatible_capabilities",
    ),
    (
        "record-reference-changed",
        409,
        "state",
        "record_view_changed",
    ),
    (
        "record-reference-unavailable",
        503,
        "storage",
        "record_delivery_unavailable",
    ),
    ("invalid-request", 400, "validation", "invalid_request"),
    ("invalid-cursor", 400, "validation", "invalid_request"),
    ("invalid-observation", 400, "validation", "invalid_request"),
    ("bad-parameters", 400, "validation", "invalid_request"),
    ("invalid", 400, "validation", "invalid_request"),
    ("context-ack-mismatch", 400, "validation", "invalid_request"),
    ("digest-mismatch", 400, "validation", "invalid_request"),
    ("request-too-large", 413, "validation", "request_too_large"),
    ("payload-too-large", 413, "validation", "request_too_large"),
    (
        "unsupported-command",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-feature",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-media-profile",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-operation",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-connector-operation",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-capability",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-owner-profile",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-media",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "unsupported-profile",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    // A private consultation with somebody who is neither a person nor an AI.
    (
        "unsupported-consultant",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "native-consultation-not-applied",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "telephone-agent-unsupported",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    (
        "telephone-audience-unsupported",
        501,
        "unsupported",
        "unsupported_feature",
    ),
    ("resync-required", 409, "state", "resync_required"),
    // The effect may have happened: recover by status or reconcile under the
    // original ID, never by a new one.
    (
        "reconciliation-required",
        409,
        "state",
        "reconciliation_required",
    ),
    (
        "cleanup-unconfirmed",
        409,
        "state",
        "reconciliation_required",
    ),
    (
        "cleanup-incomplete",
        409,
        "state",
        "reconciliation_required",
    ),
    (
        "transport-uncertain",
        409,
        "state",
        "reconciliation_required",
    ),
    (
        "provider-uncertain",
        409,
        "state",
        "reconciliation_required",
    ),
    (
        "native-confirmation-lost",
        409,
        "state",
        "reconciliation_required",
    ),
    (
        "effect-reconciliation-required",
        409,
        "state",
        "reconciliation_required",
    ),
    (
        "shutdown-incomplete",
        409,
        "state",
        "reconciliation_required",
    ),
    // Terminal state: an exact replay returns the same answer.
    ("conversation-closed", 409, "state", "conversation_closed"),
    ("closed", 409, "state", "resource_closed"),
    ("cancelled", 409, "state", "operation_cancelled"),
    ("task-effect-cancelled", 409, "state", "operation_cancelled"),
    // Operation and preparation cutoffs; none is a credential expiry.
    ("expired", 409, "state", "resource_expired"),
    ("storage-unavailable", 503, "storage", "storage_unavailable"),
    (
        "authority-busy",
        503,
        "authorization",
        "authority_unavailable",
    ),
    (
        "authority-unavailable",
        503,
        "authorization",
        "authority_unavailable",
    ),
    // A fenced, reloading or stopping Session owner. Nothing was recorded;
    // retry with the same logical operation ID.
    ("unavailable", 503, "state", "session_unavailable"),
    // The end of a fenced Session whose directory or roster is lost. Nothing
    // was recorded, and only a restart of the server can record it.
    ("recovery-required", 503, "state", "session_unavailable"),
    // Temporary; retry with the same logical operation ID. Some "not-ready"
    // producers are unmet preconditions that waiting will not fix; they are
    // to be renamed in a separate change.
    ("not-ready", 503, "state", "temporarily_unavailable"),
    ("busy", 503, "state", "temporarily_unavailable"),
    ("installation-busy", 503, "state", "temporarily_unavailable"),
    (
        "provider-unavailable",
        503,
        "state",
        "temporarily_unavailable",
    ),
    (
        "endpoint-unavailable",
        503,
        "state",
        "temporarily_unavailable",
    ),
    (
        "record-unavailable",
        503,
        "state",
        "temporarily_unavailable",
    ),
    ("operation-pending", 503, "state", "operation_pending"),
    ("handoff-pending", 503, "state", "operation_pending"),
    // The request deadline passed while it waited. Nothing was recorded by the
    // admission wait; later timeouts may follow effects (uncertain when keyed).
    ("deadline-exceeded", 504, "timeout", "deadline_exceeded"),
    ("timeout", 504, "timeout", "deadline_exceeded"),
    ("preflight-timeout", 504, "timeout", "deadline_exceeded"),
    ("capacity-exceeded", 429, "capacity", "capacity_exceeded"),
    ("conflict", 409, "conflict", "operation_conflict"),
    ("request-conflict", 409, "conflict", "operation_conflict"),
    ("revision-conflict", 409, "conflict", "operation_conflict"),
    ("task-state-conflict", 409, "conflict", "operation_conflict"),
    ("reply-conflict", 409, "conflict", "operation_conflict"),
    ("task-claim-conflict", 409, "conflict", "operation_conflict"),
    (
        "effect-state-conflict",
        409,
        "conflict",
        "operation_conflict",
    ),
    ("binding-conflict", 409, "conflict", "operation_conflict"),
    (
        "provider-binding-conflict",
        409,
        "conflict",
        "operation_conflict",
    ),
    (
        "video-participant-already-connected",
        409,
        "conflict",
        "operation_conflict",
    ),
    ("pairing-used", 409, "conflict", "operation_conflict"),
    ("stale-revision", 409, "conflict", "revision_conflict"),
    ("offer-replaced", 409, "conflict", "revision_conflict"),
    ("stale-media-epoch", 409, "conflict", "revision_conflict"),
    // An upstream media or provider step failed; the effect may have happened.
    ("webrtc-failed", 502, "provider", "upstream_failed"),
    (
        "public-native-peer-failed",
        502,
        "provider",
        "upstream_failed",
    ),
    (
        "public-native-subscription-failed",
        502,
        "provider",
        "upstream_failed",
    ),
    (
        "public-provider-unconfirmed",
        502,
        "provider",
        "upstream_failed",
    ),
    ("provider-failed", 502, "provider", "upstream_failed"),
    (
        "native-reconciliation-no-effect",
        502,
        "provider",
        "upstream_failed",
    ),
    ("internal", 500, "internal", "internal_error"),
    ("unknown-error", 500, "internal", "internal_error"),
    ("invalid-config", 500, "internal", "internal_error"),
    ("not-configured", 500, "internal", "internal_error"),
    (
        "provider-secret-unavailable",
        500,
        "internal",
        "internal_error",
    ),
];

/// Server error codes that never reach the public canonical path: client-side
/// CLI answers, Store open/recovery refusals, the media worker's own shutdown
/// check and test-support fixtures.
pub const NEVER_PUBLIC: &[&str] = &[
    "session-end-incomplete",
    "incomplete-drain",
    "configuration",
    "protocol",
    "media-backpressure",
    "invalid-response",
    "unsupported-platform",
    "unsupported-schema",
    "test-custody-retained",
    "test-custody-unobserved",
    "fixture-expected-refusal",
];

impl Problem {
    /// Closed public diagnostics: never copy private storage/provider errors.
    /// An unknown code is an internal error, never a validation refusal.
    pub fn from_error(error: &crate::Error) -> Self {
        let (_, code, category, reason) = PROBLEMS
            .iter()
            .find(|(name, ..)| *name == error.code)
            .copied()
            .unwrap_or(("internal", 500, "internal", "internal_error"));
        Self {
            code,
            category: category.into(),
            reason: reason.into(),
        }
    }

    /// The server code a received public problem came from, by the same table.
    pub fn server_code(&self) -> Option<&'static str> {
        PROBLEMS
            .iter()
            .find(|(_, code, category, reason)| {
                *code == self.code && *category == self.category && *reason == self.reason
            })
            .map(|(name, ..)| *name)
    }
}

#[cfg(test)]
mod problem_table {
    use super::*;

    #[test]
    fn every_entry_round_trips_through_its_public_problem() {
        let mut seen = std::collections::HashSet::new();
        for (name, ..) in PROBLEMS {
            assert!(seen.insert(*name), "{name} appears twice");
            assert!(
                !NEVER_PUBLIC.contains(name),
                "{name} is mapped and never public"
            );
            let problem = Problem::from_error(&crate::Error::new(*name, "fixture"));
            let back = problem
                .server_code()
                .expect("a mapped problem has a server code");
            assert_eq!(
                Problem::from_error(&crate::Error::new(back, "fixture")),
                problem
            );
        }
        let unknown = Problem::from_error(&crate::Error::new("no-such-code", "fixture"));
        assert_eq!((unknown.code, unknown.category.as_str()), (500, "internal"));
        assert_eq!(unknown.server_code(), Some("internal"));
    }

    /// Both were once produced by the server without a row here, and a client
    /// was told "500 internal" for a refusal the contract names.
    #[test]
    fn a_refused_consultant_and_an_end_only_a_restart_can_record_have_their_own_problems() {
        for (code, expected) in [
            (
                "unsupported-consultant",
                (501, "unsupported", "unsupported_feature"),
            ),
            ("recovery-required", (503, "state", "session_unavailable")),
        ] {
            let problem = Problem::from_error(&crate::Error::new(code, "fixture"));
            assert_eq!(
                (
                    problem.code,
                    problem.category.as_str(),
                    problem.reason.as_str()
                ),
                expected,
                "{code}"
            );
            assert_ne!(problem.code, 500, "{code} must not be told as internal");
        }
    }
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplyBatch {
    pub profile: String,
    pub request_id: String,
    pub envelopes: Vec<serde_json::Value>,
}

#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rejection {
    pub profile: String,
    pub problem: Problem,
}
