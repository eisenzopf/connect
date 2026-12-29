//! A provisioning decision and all dependent appearance withdrawals share
//! the same private original. The role is captured at admission and the
//! identity may already be revoked by the time its evidence is sealed.
use super::*;
use crate::provisioning::journal::IdentityRevocation;
use connect_protocol::provisioning::{ProvisioningCommand, ProvisioningOutcome};

#[derive(Serialize, Deserialize, Clone, Default)]
#[serde(deny_unknown_fields)]
pub(crate) struct AdminGrant {
    members: Vec<Appearance>,
    cancelled: Vec<(String, Invite)>,
}
impl AdminGrant {
    pub(crate) fn prepare(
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
            (
                ProvisioningCommand::RevokeIdentity {
                    identity_id,
                    expected_revision,
                    ..
                },
                ProvisioningOutcome::Identity {
                    identity_id: withdrawn,
                    revoked: true,
                    revision,
                    ..
                },
            ) if identity_id == withdrawn
                && expected_revision.checked_add(1) == Some(*revision) =>
            {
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
            (ProvisioningCommand::RevokeIdentity { .. }, _) => return Err(Error::storage()),
            _ => return Ok(None),
        }
        Ok(Some(result))
    }

    /// The original provisioning fact carries every changed appearance.
    /// Check all bindings before staging the first membership fence. The
    /// existing writer boundary sends one session-authority hint on commit
    /// and discards staged changes on rollback. Recovery only folds facts.
    pub(crate) fn stage(
        &self,
        store: &Store,
        index: &Index,
        revocation: Option<IdentityRevocation<'_>>,
    ) -> Result<()> {
        if let Some(original) = revocation {
            let state = index.0.read().map_err(storage)?;
            for change in &self.members {
                revoke(&state, change, original)?;
            }
        } else if self.members.iter().any(|a| !a.member.active) {
            return Err(Error::storage());
        }
        for a in &self.members {
            store
                .authority_writer_boundary
                .stage_membership(&a.member.conversation_id, &[&a.member.participant_id])?;
        }
        Ok(())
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

/// The sealed delta names the old epoch, never the identity's latest
/// appearance in some other Conversation. An ordinary removal has its own
/// route through member_rule and cannot supply this provisioning event.
fn revoke(state: &State, change: &Appearance, original: IdentityRevocation<'_>) -> Result<()> {
    use connect_orchestration::{
        typed::participant_membership::{
            step, Event, GuardValues, ParticipantMembership as Membership, State as Chart,
        },
        Effect,
    };
    let IdentityRevocation {
        tenant,
        identity,
        at,
        correlated,
    } = original;
    let m = &change.member;
    let room = state
        .rooms
        .get(&m.conversation_id)
        .ok_or_else(Error::storage)?;
    let previous = room.members.get(identity).ok_or_else(Error::storage)?;
    let prior = if previous.member.active {
        Membership::Active
    } else {
        Membership::Removed
    };
    let current = room.parent.as_ref().is_some_and(|parent| {
        parent.tenant == tenant && state.by_address.get(&parent.key) == Some(&m.conversation_id)
    }) && state
        .participants
        .get(&m.participant_id)
        .is_some_and(|(cid, owner)| cid == &m.conversation_id && owner == identity)
        && m.membership_epoch != 0
        && previous.member.membership_epoch == m.membership_epoch
        && previous.member.participant_id == m.participant_id
        && previous.member.conversation_id == m.conversation_id
        && previous.member.identity_id == identity
        && previous.member.role == m.role
        && previous.member.kind == m.kind
        && previous.joined == change.joined
        && previous.removed.is_none();
    let (next, row) = step(
        Chart {
            participant_membership: prior,
            ..Default::default()
        },
        Event::MembershipIdentityRevoked,
        &GuardValues {
            event_custody_matches_fact_custody: correlated
                && m.identity_id == identity
                && !m.active
                && m.removal_reason.is_none()
                && change.removed == Some(at),
            event_binding_matches_fact_binding: current,
            ..Default::default()
        },
    )
    .map_err(storage)?;
    if row.id != "ORCH-MEMBER/identity-revoked"
        || next.participant_membership != Membership::Removed
        || row.effects
            != [
                Effect::JournalChangeMembership,
                Effect::NotifyMembershipFact,
            ]
    {
        return Err(Error::storage());
    }
    #[cfg(test)]
    ROWS.with(|rows| rows.borrow_mut().push(row.id));
    Ok(())
}

#[cfg(test)]
std::thread_local! {
    static ROWS: std::cell::RefCell<Vec<&'static str>> = const { std::cell::RefCell::new(Vec::new()) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Scope;
    use connect_protocol::{conversations::CreateRequest, Limits};

    #[test]
    fn provisioning_only_withdraws_the_exact_active_grants_once() {
        let tmp = tempfile::tempdir().unwrap();
        let store =
            Store::initialize_owned_for_test(&tmp.path().join("admin.db"), Limits::default())
                .unwrap();
        let admin = store.create_identity("admin").unwrap().id;
        let subject = store.create_identity("subject").unwrap().id;
        let key = store
            .issue(&admin, Scope::operator(), crate::now() + 600)
            .unwrap()
            .id;
        let open = |name: &str| {
            let Outcome::Conversation(room) = store
                .execute(
                    &key,
                    &Operation::Create {
                        request_id: name.into(),
                        request: CreateRequest::persistent(vec![subject.clone()]),
                    },
                )
                .unwrap()
            else {
                panic!("conversation expected")
            };
            room.id
        };
        let prior = open("prior");
        let first = open("first");
        let second = open("second");
        let snapshot = store.membership_snapshot(&key, &prior).unwrap();
        let removed = snapshot
            .participants
            .iter()
            .find(|m| m.identity_id == subject)
            .unwrap();
        ROWS.take();
        store
            .execute_membership(
                &key,
                MembershipRequest {
                    operation_id: "remove".into(),
                    conversation_id: prior,
                    expected_revision: snapshot.revision,
                    change: MembershipAction::Remove {
                        participant_id: removed.participant_id.clone(),
                        reason: None,
                    },
                },
            )
            .unwrap();
        assert!(ROWS.take().is_empty());

        let grants = index(&store.connection().unwrap()).unwrap();
        {
            let state = grants.0.read().unwrap();
            let room = &state.rooms[&first];
            let mut change = room.members[&subject].clone();
            change.member.active = false;
            change.removed = Some(10);
            let original = IdentityRevocation {
                tenant: &room.parent.as_ref().unwrap().tenant,
                identity: &subject,
                at: 10,
                correlated: true,
            };
            for invalid in [
                IdentityRevocation {
                    tenant: "foreign",
                    ..original
                },
                IdentityRevocation {
                    correlated: false,
                    ..original
                },
                IdentityRevocation { at: 11, ..original },
                IdentityRevocation {
                    identity: &admin,
                    ..original
                },
            ] {
                assert!(revoke(&state, &change, invalid).is_err());
            }
            let mut stale = change.clone();
            stale.member.membership_epoch += 1;
            assert!(revoke(&state, &stale, original).is_err());
            change.member.conversation_id = second.clone();
            assert!(revoke(&state, &change, original).is_err());
            assert!(ROWS.take().is_empty());
        }
        let command = |expected_revision| ProvisioningCommand::RevokeIdentity {
            operation_id: "revoke".into(),
            identity_id: subject.clone(),
            expected_revision,
        };
        assert!(store.execute_provisioning(&key, command(1)).is_err());
        assert!(ROWS.take().is_empty());
        let outcome = store.execute_provisioning(&key, command(0)).unwrap();
        assert_eq!(ROWS.take(), ["ORCH-MEMBER/identity-revoked"; 2]);
        for cid in [&first, &second] {
            let snapshot = store.membership_snapshot(&key, cid).unwrap();
            assert_eq!(snapshot.participants.len(), 1);
            assert_eq!(snapshot.participants[0].identity_id, admin);
        }
        assert_eq!(
            store.execute_provisioning(&key, command(0)).unwrap(),
            outcome
        );
        assert!(ROWS.take().is_empty());
    }
}
