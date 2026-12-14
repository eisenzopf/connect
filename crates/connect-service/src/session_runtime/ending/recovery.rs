//! Keep only the unresolved admission obligation. No worker, live Session,
//! media attachment or permission is reconstructed from a journal record.
use super::durable;
use connect_session_runtime::SessionId;
use std::collections::HashMap;

/// Each installation has one Session namespace. Its Session IDs are unique
/// across conversations. Keep the exact original for later reconciliation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct UnresolvedEnds(HashMap<SessionId, durable::OpKey>);

impl UnresolvedEnds {
    pub(crate) fn retain(&mut self, row: &durable::OperationRecord) -> durable::Result<()> {
        if row.command != durable::Command::SessionEnd || row.status()? != durable::Status::Unknown
        {
            return Ok(());
        }
        let (scope, _) = super::source(row)?;
        let id = SessionId::new(scope.session_id.as_str())
            .map_err(|_| durable::Error::Invalid("unresolved end Session ID"))?;
        if self.0.insert(id, row.op).is_some_and(|old| old != row.op) {
            return Err(durable::Error::Conflict(
                "multiple unresolved ends of one Session",
            ));
        }
        Ok(())
    }

    pub(crate) fn contains(&self, session: &SessionId) -> bool {
        self.0.contains_key(session)
    }
}
