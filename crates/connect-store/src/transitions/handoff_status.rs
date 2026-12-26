//! Get routes metadata only. The caller verifies the current actor, scope
//! and exact operation sources under file authority. Any recovery that
//! needs a write still goes through the separately guarded command path.
use super::*;
use crate::installation_ownership::ConnectionGuard;
use crate::{AuthorityWait, InstallationOwnership};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

pub(crate) enum OperationSql<'a> {
    Command(ConnectionGuard<'a>),
    Snapshot {
        _facts: Option<crate::authority_facts::Interval>,
        connection: crate::events::snapshot_reader::Reader<'a>,
        _owner: Option<Arc<InstallationOwnership>>,
    },
}
impl Deref for OperationSql<'_> {
    type Target = Connection;
    fn deref(&self) -> &Connection {
        match self {
            Self::Command(c) => c,
            Self::Snapshot { connection, .. } => connection,
        }
    }
}
impl DerefMut for OperationSql<'_> {
    fn deref_mut(&mut self) -> &mut Connection {
        match self {
            Self::Command(c) => c,
            Self::Snapshot { connection, .. } => connection,
        }
    }
}
impl<'a> OperationSql<'a> {
    pub(crate) fn snapshot(store: &'a Store, wait: Option<&AuthorityWait>) -> Result<Self> {
        let owner = store.runtime_ownership.permit(&store.path)?;
        let connection = store.snapshot_reader.take(wait)?;
        if let Some(owner) = &owner {
            owner.check(&store.path)?;
        }
        Ok(Self::Snapshot {
            _facts: crate::authority_facts::Interval::begin(&connection, owner.as_ref()),
            connection,
            _owner: owner,
        })
    }

    pub(crate) fn get_metadata(
        store: &'a Store,
        credential: &str,
        operation: &str,
        wait: &AuthorityWait,
    ) -> Result<Self> {
        wait.check()?;
        let reader = match Self::snapshot(store, None) {
            Ok(reader) => reader,
            // A generic Get can use its normal path when the shared reader pool
            // is busy. Refuse promptly if the command connection is busy too.
            Err(error) if error.code == "authority-busy" => {
                let fallback = store.try_connection().map(Self::Command);
                #[cfg(test)]
                if fallback.as_ref().is_err_and(|e| e.code == "authority-busy") {
                    if let Some(probe) = READERS_BUSY.take() {
                        probe();
                    }
                }
                return fallback;
            }
            Err(error) => return Err(error),
        };
        // A mounted reader is bound to the same published Rust owner as
        // the command handle. Keep it even on a fresh name. The caller
        // resolves the exact issuer and any sealed historical reference
        // under that owner's generation. A speculative lookup here would
        // race publication and repeat the credential check.
        if crate::operations::application::history::installed(&reader)?.is_some() {
            wait.check()?;
            return Ok(reader);
        }
        // A private Session signal has no operations row. A same-name
        // receipt in another tenant may influence the reader pool only.
        // The caller still checks exact credential, original and roster.
        if store.signal_candidate(operation)?.is_some() || store.ice_candidate(operation)? {
            return Ok(reader);
        }
        if native_control::candidate(&reader, operation)? {
            return Ok(reader);
        }
        // This indexed classification makes no authorization or recovery decision.
        let original: bool = crate::authority_facts::one(&reader, "SELECT EXISTS(SELECT 1 FROM credentials k JOIN identities i ON i.id=k.identity_id
             JOIN operations o ON o.tenant_id=i.tenant_id AND o.owner_id=i.id
             WHERE k.id=?1 AND o.operation_id=?2 AND o.ledger_version=1 AND o.command_type IN ('session.handoff','connection.replace'))", params![credential,operation], |r| r.get(0))?;
        if original {
            return Ok(reader);
        }
        drop(reader);
        store.try_connection_with_wait(wait).map(Self::Command)
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static READERS_BUSY: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
mod tests;
