//! A read-only SQL lane for the exact original handoff. Routing selects a
//! connection only; the caller still verifies the current actor, scope and
//! operation sources under the file authority in its own SQL snapshot.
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
                return store.try_connection().map(Self::Command);
            }
            Err(error) => return Err(error),
        };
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
