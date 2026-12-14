//! Prove that every current physical source for the exact participant
//! is in the read. A different admission with the same names is stale.
use super::*;
use registry::RoleRoster;

impl Store {
    pub(super) fn check_role_roster(
        &self,
        native: &[Arc<NativeMediaOrigin>],
        conversation: &str,
        session: &str,
        participant: &str,
        epoch: u64,
        expected: &mut BTreeSet<(String, u64)>,
    ) -> Result<RoleRoster> {
        let mut supplied = BTreeMap::new();
        for n in native.iter().filter(|n| n.session_active().is_some()) {
            if n.session_offer_live() != Some(true)
                || supplied.insert(n.runtime_connection_id(), n).is_some()
            {
                return Err(Error::forbidden());
            }
        }
        if supplied.is_empty() && !expected.is_empty() {
            let owner = self.require_runtime_owner()?;
            if let Some(empty) = owner
                .session_offers
                .watch_empty(&owner, conversation, session)?
            {
                return Ok(empty);
            }
        }
        let (active, generation) = self.session_roster(conversation, session)?;
        for member in active
            .iter()
            .filter(|n| n.participant_id() == participant && n.membership_epoch() == epoch)
        {
            if member.conversation_id() != conversation
                || member.session_id() != session
                || !supplied
                    .remove(member.runtime_connection_id())
                    .is_some_and(|n| Arc::ptr_eq(n, member))
                || !expected.insert((member.connection_id().to_owned(), member.generation()))
            {
                return Err(Error::forbidden());
            }
        }
        if !supplied.is_empty() || !generation.current() {
            return Err(Error::forbidden());
        }
        Ok(RoleRoster::Published(generation))
    }

    pub(super) fn legacy_role_sources(
        &self,
        c: &Connection,
        conversation: &str,
        session: &str,
        participant: &str,
        epoch: u64,
    ) -> Result<BTreeSet<(String, u64)>> {
        // Every live observed physical source of this member must be represented.
        // A partial registry snapshot cannot lend another device's permissions.
        let mut q=c.prepare("SELECT n.id,n.generation FROM connections n JOIN sessions s ON s.id=n.session_id WHERE s.conversation_id=?1 AND n.session_id=?2 AND n.participant_id=?3 AND n.membership_epoch=?4 AND n.state IN ('ready','active','held') AND n.observed_runtime_id=?5 AND (EXISTS(SELECT 1 FROM native_connection_lifetimes l WHERE l.connection_id=n.id AND l.generation=n.generation AND l.runtime_epoch=?5 AND l.retired=0) OR EXISTS(SELECT 1 FROM telephone_connection_lifetimes l WHERE l.connection_id=n.id AND l.generation=n.generation AND l.runtime_epoch=?5 AND l.retired=0)) LIMIT ?6").map_err(|_|Error::storage())?;
        let current = q
            .query_map(
                params![
                    conversation,
                    session,
                    participant,
                    epoch,
                    self.runtime_epoch(),
                    self.limits().connections + 1
                ],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?)),
            )
            .map_err(|_| Error::storage())?
            .collect::<std::result::Result<BTreeSet<_>, _>>()
            .map_err(|_| Error::storage())?;
        Ok(current)
    }
}
