//! Current disposable Core inputs, resolved under the exact Session command fence.
use connect_protocol::{membership::MemberView, session_control::SessionView};

/// Checked facts, not a reusable grant. The caller must keep the originating
/// PeerAuthorityGuard alive through the synchronous Core projection/attachment.
#[derive(Clone)]
pub struct PeerSessionProjection {
    pub session: SessionView,
    /// Stable journal address and Session audience identity from the same
    /// resource projection. Neither field is taken from a command.
    pub conversation_k: i64,
    pub initiator_identity: String,
    pub actor: MemberView,
    /// The durable Conversation revision governs this membership view; Core
    /// must never mutate/persist a competing membership registry.
    pub conversation_revision: u64,
    pub present: bool,
}
