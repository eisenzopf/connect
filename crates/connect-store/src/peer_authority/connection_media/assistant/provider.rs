//! Public assistant sessions (D6 commands C1, C2): the Store keeps only the
//! receipt's listing row (`receipt.rs`). Live state is the Session runtime's;
//! operations, effects and receipts are connect-durable's.
use super::*;
use rusqlite::{OptionalExtension, TransactionBehavior};

/// When the context reaches the provider: inline in the creation request, or
/// exported over the session's socket after creation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssistantProviderTiming {
    AfterCreation,
    Initialization,
}

mod receipt;
pub use receipt::{AssistantObservationOrigin, AssistantReceiptIndex, OwnedAssistantMemory};

impl Store {
    /// The receipt writes the Conversation's listing and depends on the same
    /// live physical Connection from the selected context. Acquire both once,
    /// before opening its SQL transaction.
    fn native_assistant_reservation_authority(
        &self,
        origin: &NativeMediaOrigin,
    ) -> Result<Arc<AuthorityGuardSet>> {
        self.stable_authority(
            &crate::AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let mut scopes = crate::authority_admission::conversation_scopes(
                    &c,
                    origin.conversation_id(),
                    AuthorityMode::Write,
                )?;
                scopes.push(AuthorityScope::connection(
                    origin.connection_id(),
                    AuthorityMode::Read,
                )?);
                AuthorityScope::merged(&scopes)
            },
        )
    }
}
