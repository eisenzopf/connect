//! A provisioning decision and all dependent appearance withdrawals share
//! the same private original. The role is captured at admission and the
//! identity may already be revoked by the time its evidence is sealed.
use super::*;
use connect_protocol::provisioning::{ProvisioningCommand, ProvisioningOutcome};

#[derive(Serialize, Deserialize, Clone, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct AdminGrant {
    members: Vec<Appearance>,
    cancelled: Vec<(String, Invite)>,
}
impl AdminGrant {
    pub(crate) fn prepare(
        store: &Store,
        c: &Connection,
        command: &ProvisioningCommand,
        outcome: &ProvisioningOutcome,
        at: i64,
    ) -> Result<Option<Self>> {
        let mut result = Self::default();
        match (command, outcome) {
            (
                ProvisioningCommand::Participant { role, .. },
                ProvisioningOutcome::Participant {
                    identity_id,
                    conversation_id,
                    participant_id,
                    membership_epoch,
                },
            ) => {
                let person = crate::identity::directory::lookup(c, identity_id)?;
                if person.revoked {
                    return Err(Error::forbidden());
                }
                let kind = person.kind;
                result.members.push(Appearance {
                    member: MemberView {
                        identity_id: identity_id.clone(),
                        conversation_id: conversation_id.clone(),
                        participant_id: participant_id.clone(),
                        membership_epoch: *membership_epoch,
                        role: role.clone(),
                        active: true,
                        removal_reason: None,
                        kind: serde_json::from_value(serde_json::Value::String(kind))
                            .map_err(storage)?,
                    },
                    joined: at,
                    removed: None,
                });
                for mut invite in command::invites(c, conversation_id, identity_id, false)? {
                    invite.state = "cancelled".into();
                    result.cancelled.push((conversation_id.clone(), invite));
                }
            }
            (ProvisioningCommand::RevokeIdentity { identity_id, .. }, _) => {
                let grants = index(c).ok_or_else(Error::storage)?;
                let state = grants.0.read().map_err(storage)?;
                for key in state.by_member.get(identity_id).into_iter().flatten() {
                    let cid = state.by_address.get(key).ok_or_else(Error::storage)?;
                    let current = state
                        .rooms
                        .get(cid)
                        .and_then(|room| room.members.get(identity_id))
                        .ok_or_else(Error::storage)?;
                    if current.member.active {
                        let mut withdrawn = current.clone();
                        withdrawn.member.active = false;
                        withdrawn.member.removal_reason = None;
                        withdrawn.removed = Some(at);
                        result.members.push(withdrawn);
                    }
                }
                result
                    .members
                    .sort_by(|a, b| a.member.conversation_id.cmp(&b.member.conversation_id));
                // A principal can appear on both sides of an invitation.
                // Each pending sequence owns exactly one cancellation.
                let pending: BTreeMap<_, _> = [&state.by_invitee, &state.by_inviter]
                    .into_iter()
                    .filter_map(|index| index.get(identity_id))
                    .flat_map(|entries| entries.iter())
                    .collect();
                for (cid, id) in pending.into_values() {
                    let mut invite = state
                        .rooms
                        .get(cid)
                        .and_then(|room| room.invites.get(id))
                        .ok_or_else(Error::storage)?
                        .clone();
                    invite.state = "cancelled".into();
                    result.cancelled.push((cid.clone(), invite));
                }
            }
            _ => return Ok(None),
        }
        for a in &result.members {
            store
                .authority_writer_boundary
                .stage_membership(&a.member.conversation_id, &[&a.member.participant_id])?;
        }
        Ok(Some(result))
    }

    pub(super) fn apply(&self, state: &mut State) -> Result<()> {
        for a in &self.members {
            let m = &a.member;
            state.bind_participant(m)?;
            let room = state.rooms.entry(m.conversation_id.clone()).or_default();
            if let Some(old) = room.members.get(&m.identity_id) {
                if m.active
                    || !old.member.active
                    || old.member.participant_id != m.participant_id
                    || old.member.membership_epoch != m.membership_epoch
                {
                    return Err(Error::storage());
                }
            }
            room.members.insert(m.identity_id.clone(), a.clone());
            room.advances = room.advances.checked_add(1).ok_or_else(Error::storage)?;
        }
        for (cid, inv) in &self.cancelled {
            state.install_invite(cid, inv.clone())?;
        }
        Ok(())
    }

    pub(crate) fn publish(&self, index: &Index) -> Result<()> {
        let mut state = index.0.write().map_err(storage)?;
        self.apply(&mut state)
    }
}
