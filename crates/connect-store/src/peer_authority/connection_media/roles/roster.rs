//! Prove that every current physical source for the exact participant
//! is in the read. A different admission with the same names is stale.
use super::*;
use registry::RoleRoster;
use std::collections::HashMap;

/// A connection on the older path that this runtime still observes.
const LIVE: &str = "n.state IN ('ready','active','held') \
     AND n.observed_runtime_id=?2 \
     AND (EXISTS(SELECT 1 FROM current_native_lifetimes l WHERE l.connection_id=n.id \
     AND l.generation=n.generation \
     AND l.runtime_epoch=?2 \
     AND l.retired=0) OR EXISTS(SELECT 1 FROM telephone_connection_lifetimes l WHERE l.connection_id=n.id \
     AND l.generation=n.generation \
     AND l.runtime_epoch=?2 \
     AND l.retired=0))";

/// How many of those each member of a Session holds, by original epoch.
pub(crate) fn legacy_connection_counts(
    c: &Connection,
    session: &str,
    runtime: &str,
) -> Result<HashMap<(String, u64), usize>> {
    let mut q = c
        .prepare_cached(&format!(
            "SELECT n.participant_id,n.membership_epoch,count(*) FROM current_native_connections n
             WHERE n.session_id=?1 AND {LIVE} GROUP BY 1,2"
        ))
        .map_err(|_| Error::storage())?;
    let counts = q
        .query_map([session, runtime], |r| {
            Ok(((r.get(0)?, r.get(1)?), r.get(2)?))
        })
        .map_err(|_| Error::storage())?
        .collect::<std::result::Result<_, _>>();
    counts.map_err(|_| Error::storage())
}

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
        crate::runtime_membership::adapters::ready(c, conversation, session)?;
        let mut q=c.prepare(&format!("SELECT n.id,n.generation FROM current_native_connections n WHERE n.session_id=?1 AND n.participant_id=?3 AND n.membership_epoch=?4 AND {LIVE} LIMIT ?5")).map_err(|_|Error::storage())?;
        let current = q
            .query_map(
                params![
                    session,
                    self.runtime_epoch(),
                    participant,
                    epoch,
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
