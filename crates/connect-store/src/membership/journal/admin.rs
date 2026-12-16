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
                let kind: String = c
                    .query_row(
                        "SELECT kind FROM identities WHERE id=?1 AND revoked=0",
                        [identity_id],
                        |row| row.get(0),
                    )
                    .map_err(storage)?;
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
                let rows = crate::authority_facts::all(
                    c,
                    "SELECT conversation_id,participant_id,kind,role,membership_epoch,joined_at
                    FROM participants WHERE identity_id=?1 AND active=1 ORDER BY conversation_id",
                    params![identity_id],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, u64>(4)?,
                            row.get::<_, i64>(5)?,
                        ))
                    },
                )?;
                for (conversation_id, participant_id, kind, role, membership_epoch, joined) in rows
                {
                    result.members.push(Appearance {
                        member: MemberView {
                            identity_id: identity_id.clone(),
                            conversation_id,
                            participant_id,
                            membership_epoch,
                            role,
                            active: false,
                            removal_reason: None,
                            kind: serde_json::from_value(serde_json::Value::String(kind))
                                .map_err(storage)?,
                        },
                        joined,
                        removed: Some(at),
                    });
                }
                result.cancelled=crate::authority_facts::all(c,"SELECT conversation_id,sequence,id,identity_id,inviter_id,kind,role,expires_at,created_at
                    FROM membership_invitations WHERE state='pending' AND (identity_id=?1 OR inviter_id=?1) ORDER BY sequence",
                    params![identity_id],|row|Ok((row.get(0)?,Invite{sequence:row.get(1)?,id:row.get(2)?,identity:row.get(3)?,
                        inviter:row.get(4)?,kind:row.get(5)?,role:row.get(6)?,expires:row.get(7)?,created:row.get(8)?,
                        state:"cancelled".into(),joined:None})))?;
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
            state
                .rooms
                .entry(cid.clone())
                .or_default()
                .invites
                .insert(inv.id.clone(), inv.clone());
        }
        Ok(())
    }

    pub(crate) fn publish(&self, index: &Index) -> Result<()> {
        let mut state = index.0.write().map_err(storage)?;
        self.apply(&mut state)
    }
}
