//! Check the current authenticated caller and every asserted resource before
//! projecting or cancelling a live or recovered replacement.
use super::durable_sink::OperationKey;
use super::replace_submit::{Caller, Named};
use connect_protocol::transitions::{id, OperationAction};
use connect_protocol::{Error, Result};
use connect_store::PeerOperationClaim;

impl OperationKey {
    /// Internal reservations, recovery and effects use the same scoped key.
    /// The public record keeps the caller's original operation ID.
    pub(crate) fn replacement_id(&self) -> Option<connect_session_runtime::OriginalId> {
        super::durable_sink::replacement_id(self.keys.tenant, self.keys.principal, &self.operation)
    }
}

impl Caller {
    pub(crate) fn require_current_replace(&self) -> Result<()> {
        if self.may_replace
            && self.keys.is_some()
            && self
                .expires_at
                .is_some_and(|until| until > chrono::Utc::now().timestamp())
        {
            Ok(())
        } else {
            Err(Error::forbidden())
        }
    }

    pub(crate) fn authorize_status(&self, claim: &PeerOperationClaim, named: &Named) -> Result<()> {
        self.require_current_replace()?;
        for (asserted, actual) in [
            (&claim.conversation_id, &named.conversation_id),
            (&claim.session_id, &named.session_id),
            (&claim.connection_id, &named.connection_id),
        ] {
            if asserted.is_some() && asserted != actual {
                return Err(Error::forbidden());
            }
        }
        match &claim.action {
            OperationAction::Get { operation_id } if self.may_read_operation => id(operation_id),
            OperationAction::Cancel {
                operation_id,
                target_operation_id,
                reason,
            } if self.may_cancel_operation => {
                id(operation_id)?;
                id(target_operation_id)?;
                if operation_id == target_operation_id
                    || reason
                        .as_ref()
                        .is_some_and(|r| r.len() > 512 || r.chars().any(char::is_control))
                {
                    return Err(Error::new("invalid-request", "Invalid cancel decision"));
                }
                Ok(())
            }
            OperationAction::Reconcile {
                operation_id,
                target_operation_id,
                release: Some(_),
                ..
            } if self.may_release => {
                id(operation_id)?;
                id(target_operation_id)?;
                if operation_id == target_operation_id || !claim.action.well_formed() {
                    return Err(Error::new("invalid-request", "Invalid release decision"));
                }
                Ok(())
            }
            _ => Err(Error::forbidden()),
        }
    }
}
