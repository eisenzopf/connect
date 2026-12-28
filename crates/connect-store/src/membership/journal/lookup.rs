//! The installation owns invitation and grant lookups. Bootstrap adopts the
//! pre-journal tuples once. Live commands and cold replay maintain the same
//! ordered pending set, including cancellations made by provisioning.
use super::*;
use std::collections::BTreeSet;

/// Keep inherited source/target tuples separate. They need not form the
/// Cartesian product that a newly issued share represents.
pub(super) struct Adopted {
    pub(super) grant: Share,
    targets: BTreeSet<String>,
}

pub(super) fn bootstrap(c: &Connection, state: &mut State) -> Result<()> {
    // Prior receipts can permit their own cleanup after withdrawal. Preserve
    // the actual issuer, room and epoch. A receipt never grants a new action.
    let mut statement = c.prepare("SELECT o.owner_id,o.operation_id,o.state,o.conversation_id,x.actor_participant_id,x.actor_membership_epoch
        FROM main.operation_control_receipts x JOIN main.operations o ON x.operation_record_id=o.record_id
        WHERE json_extract(o.intent_json,'$.op')='membership'").map_err(storage)?;
    let mut rows = statement.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let key = (row.get(0).map_err(storage)?, row.get(1).map_err(storage)?);
        let origin = match (
            row.get::<_, String>(2).map_err(storage)?.as_str(),
            row.get::<_, Option<String>>(4).map_err(storage)?,
            row.get::<_, Option<u64>>(5).map_err(storage)?,
        ) {
            ("completed", Some(pid), Some(epoch)) => {
                Some((row.get(3).map_err(storage)?, pid, epoch))
            }
            _ => None,
        };
        if state.adopted_origins.insert(key, origin).is_some() {
            return Err(Error::storage());
        }
    }
    let mut statement = c.prepare("SELECT conversation_id,sequence,id,identity_id,inviter_id,kind,role,expires_at,created_at,state,joined_epoch FROM main.membership_invitations ORDER BY sequence").map_err(storage)?;
    let mut rows = statement.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let cid: String = row.get(0).map_err(storage)?;
        let invite = Invite {
            sequence: row.get(1).map_err(storage)?,
            id: row.get(2).map_err(storage)?,
            identity: row.get(3).map_err(storage)?,
            inviter: row.get(4).map_err(storage)?,
            kind: row.get(5).map_err(storage)?,
            role: row.get(6).map_err(storage)?,
            expires: row.get(7).map_err(storage)?,
            created: row.get(8).map_err(storage)?,
            state: row.get(9).map_err(storage)?,
            joined: row.get(10).map_err(storage)?,
        };
        state.invitation_high = state.invitation_high.max(invite.sequence);
        state.install_invite(&cid, invite)?;
    }
    let mut statement = c.prepare("SELECT conversation_id,id,owner_id,provenance,created_at,revoked_by,active FROM main.history_shares").map_err(storage)?;
    let mut rows = statement.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let cid: String = row.get(0).map_err(storage)?;
        let grant = Share {
            id: row.get(1).map_err(storage)?,
            owner: row.get(2).map_err(storage)?,
            provenance: row.get(3).map_err(storage)?,
            created: row.get(4).map_err(storage)?,
            revoked: row.get(5).map_err(storage)?,
            targets: Vec::new(),
            sources: Vec::new(),
            versions: Vec::new(),
        };
        if grant.revoked.is_none() != row.get::<_, bool>(6).map_err(storage)? {
            return Err(Error::storage());
        }
        let room = state.rooms.get_mut(&cid).ok_or_else(Error::storage)?;
        room.adopted.insert(
            grant.id.clone(),
            Adopted {
                grant,
                targets: BTreeSet::new(),
            },
        );
    }
    let mut statement = c.prepare("SELECT conversation_id,kind,source_id,participant_id,membership_epoch,sharing_id FROM main.history_share_items").map_err(storage)?;
    let mut rows = statement.query([]).map_err(storage)?;
    while let Some(row) = rows.next().map_err(storage)? {
        let cid: String = row.get(0).map_err(storage)?;
        let pid: String = row.get(3).map_err(storage)?;
        let id: String = row.get(5).map_err(storage)?;
        let (_, identity) = state
            .participants
            .get(&pid)
            .filter(|(room, _)| room == &cid)
            .ok_or_else(Error::storage)?;
        let room = state.rooms.get_mut(&cid).ok_or_else(Error::storage)?;
        let old = room.adopted.get_mut(&id).ok_or_else(Error::storage)?;
        old.targets.insert(identity.clone());
        if old.grant.revoked.is_none() {
            let key = (
                row.get(1).map_err(storage)?,
                row.get(2).map_err(storage)?,
                pid,
                row.get(4).map_err(storage)?,
            );
            room.inherited.entry(key).or_default().push(id);
        }
    }
    Ok(())
}

impl State {
    pub(super) fn install_invite(&mut self, cid: &str, inv: Invite) -> Result<()> {
        let room = self.rooms.get_mut(cid).ok_or_else(Error::storage)?;
        if inv.state == "pending" {
            if room.invites.contains_key(&inv.id)
                || room.pending.insert(inv.sequence, inv.id.clone()).is_some()
                || self
                    .by_invitee
                    .entry(inv.identity.clone())
                    .or_default()
                    .insert(inv.sequence, (cid.into(), inv.id.clone()))
                    .is_some()
                || self
                    .by_inviter
                    .entry(inv.inviter.clone())
                    .or_default()
                    .insert(inv.sequence, (cid.into(), inv.id.clone()))
                    .is_some()
            {
                return Err(Error::storage());
            }
        } else if let Some(old) = room.invites.get(&inv.id) {
            if old.sequence != inv.sequence
                || old.identity != inv.identity
                || old.inviter != inv.inviter
            {
                return Err(Error::storage());
            }
            room.pending.remove(&inv.sequence);
            for (index, who) in [
                (&mut self.by_invitee, &inv.identity),
                (&mut self.by_inviter, &inv.inviter),
            ] {
                if let Some(pending) = index.get_mut(who) {
                    pending.remove(&inv.sequence);
                    if pending.is_empty() {
                        index.remove(who);
                    }
                }
            }
        }
        room.invites.insert(inv.id.clone(), inv);
        Ok(())
    }
}

impl Index {
    #[cfg(test)]
    pub(crate) fn omit_cancellations_for_test(&self) {
        self.0.write().unwrap().unnamed_cancellations = true;
    }

    #[cfg(test)]
    pub(crate) fn invitation_state_for_test(&self, cid: &str, id: &str) -> String {
        self.0.read().unwrap().rooms[cid].invites[id].state.clone()
    }

    #[cfg(test)]
    pub(crate) fn save_refusals_for_test(&self, on: bool) {
        self.0.write().unwrap().saved_refusals = on;
    }

    #[cfg(test)]
    pub(super) fn saves_refusals_for_test(&self) -> bool {
        self.0.read().unwrap().saved_refusals
    }

    /// Fixtures whose caller must not be the creator, who always manages.
    #[cfg(test)]
    pub(crate) fn set_creator_for_test(&self, cid: &str, creator: &str) {
        let mut state = self.0.write().unwrap();
        let room = state.rooms.get_mut(cid).unwrap();
        room.parent.as_mut().unwrap().creator = Some(creator.into());
    }

    pub(in crate::membership) fn prior_member(&self, issuer: &str, id: &str) -> Result<bool> {
        let state = self.0.read().map_err(storage)?;
        let key = (issuer.to_owned(), id.to_owned());
        Ok(state.originals.get(&key).is_some_and(|d| d.task.is_none())
            || state.adopted_origins.contains_key(&key))
    }

    pub(in crate::membership) fn cleanup(&self, own: &MemberView, id: &str) -> Result<bool> {
        let state = self.0.read().map_err(storage)?;
        let key = (own.identity_id.clone(), id.to_owned());
        if let Some(d) = state.originals.get(&key) {
            return Ok(d.result.is_ok()
                && d.request.conversation_id == own.conversation_id
                && d.origin.as_ref().is_some_and(|(pid, epoch)| {
                    pid == &own.participant_id && *epoch == own.membership_epoch
                }));
        }
        Ok(state
            .adopted_origins
            .get(&key)
            .and_then(Option::as_ref)
            .is_some_and(|(cid, pid, epoch)| {
                cid == &own.conversation_id
                    && pid == &own.participant_id
                    && *epoch == own.membership_epoch
            }))
    }

    pub(in crate::membership) fn invitation(
        &self,
        cid: &str,
        id: &str,
    ) -> Result<(InvitationView, String)> {
        let state = self.0.read().map_err(storage)?;
        let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
        let invite = room.invites.get(id).ok_or_else(Error::forbidden)?;
        let revision = room
            .parent
            .as_ref()
            .ok_or_else(Error::storage)?
            .revision
            .checked_add(room.advances)
            .ok_or_else(Error::storage)?;
        Ok((
            InvitationView {
                invitation_id: id.into(),
                conversation_id: cid.into(),
                identity_id: invite.identity.clone(),
                expires_at: invite.expires,
                state: invite.state.clone(),
                conversation_revision: revision,
            },
            invite.inviter.clone(),
        ))
    }

    pub(in crate::membership) fn invitation_high(&self) -> Result<i64> {
        Ok(self.0.read().map_err(storage)?.invitation_high)
    }

    pub(in crate::membership) fn next_invitation(
        &self,
        who: &str,
        tenant: &str,
        after: i64,
        high: i64,
        at: i64,
    ) -> Result<Option<(i64, String, String, String)>> {
        use std::ops::Bound::{Excluded, Included};
        let state = self.0.read().map_err(storage)?;
        let Some(pending) = state.by_invitee.get(who) else {
            return Ok(None);
        };
        for (&sequence, (cid, id)) in pending.range((Excluded(after), Included(high))) {
            let room = state.rooms.get(cid).ok_or_else(Error::storage)?;
            let info = room.parent.as_ref().ok_or_else(Error::storage)?;
            let inv = room.invites.get(id).ok_or_else(Error::storage)?;
            if !info.closed && info.tenant == tenant && inv.expires > at {
                return Ok(Some((
                    sequence,
                    id.clone(),
                    cid.clone(),
                    inv.inviter.clone(),
                )));
            }
        }
        Ok(None)
    }

    pub(in crate::membership) fn share_scope(
        &self,
        cid: &str,
        id: &str,
    ) -> Result<(String, Vec<String>)> {
        let state = self.0.read().map_err(storage)?;
        let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
        if let Some(old) = room.adopted.get(id) {
            return Ok((
                old.grant.owner.clone(),
                old.targets.iter().cloned().collect(),
            ));
        }
        let row = room.shares.get(id).ok_or_else(Error::forbidden)?;
        Ok((
            row.owner.clone(),
            row.targets.iter().map(|a| a.identity.clone()).collect(),
        ))
    }

    pub(in crate::membership) fn share_active(&self, cid: &str, id: &str) -> Result<bool> {
        let state = self.0.read().map_err(storage)?;
        let room = state.rooms.get(cid).ok_or_else(Error::forbidden)?;
        Ok(room.share_record(id)?.revoked.is_none())
    }
}

impl Room {
    pub(super) fn share_record(&self, id: &str) -> Result<&Share> {
        self.shares
            .get(id)
            .or_else(|| self.adopted.get(id).map(|old| &old.grant))
            .ok_or_else(Error::forbidden)
    }
}
