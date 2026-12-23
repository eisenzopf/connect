//! Default roles change only with the exact public, confirmed movement.
//! Both notices are in the same ordered append and share its frozen audience.
use super::*;
use crate::ConfirmedHandoff;
use connect_session_runtime::membership::Role;

pub(crate) struct RoleChange {
    index: Arc<Index>,
    writer: Arc<Durable>,
    cid: String,
    revision: u64,
    rows: [Move; 2],
    audience: Vec<Address>,
}
/// A member's new default role, and the open invitations its loss of the
/// manager role cancels.
#[derive(Clone)]
pub(super) struct Move {
    pub(super) row: Appearance,
    pub(super) cancelled: Vec<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Notice {
    pub(super) cid: String,
    revision: u64,
    ordinal: u8,
    movement: [u8; 32],
    pub(super) row: Appearance,
    pub(super) audience: Vec<Address>,
    /// A notice from before invitations ended with the role names none. They
    /// stayed open then, and a later join in the same journal relies on that.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    cancelled: Vec<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Signed {
    pub(super) notice: Notice,
    seal: [u8; 32],
}

pub(crate) fn prepare_roles(
    c: &Connection,
    cid: &str,
    handoff: &ConfirmedHandoff,
) -> Result<Option<RoleChange>> {
    let Some(index) = index(c) else {
        return Ok(None);
    };
    let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
    let writer = owner
        .session_writer
        .get()
        .and_then(|s| s.durable.upgrade())
        .ok_or_else(Error::storage)?;
    let revision = handoff.conversation_revision.ok_or_else(conflict)?;
    if provisioned_revision(c, cid)?.checked_add(1) != Some(revision)
        || handoff.incoming == handoff.outgoing
    {
        return Err(conflict());
    }
    let mut old = command::appearance(c, cid, &handoff.outgoing)?;
    let mut new = command::appearance(c, cid, &handoff.incoming)?;
    if old.member.membership_epoch != handoff.prior_epoch
        || new.member.membership_epoch != handoff.epoch
    {
        return Err(Error::forbidden());
    }
    let rows = {
        let state = index.0.read().map_err(storage)?;
        let room = state.rooms.get(cid).ok_or_else(Error::storage)?;
        [(&mut old, "observer"), (&mut new, handoff.role.as_str())].map(|(row, role)| {
            let cancelled = ends(room, &row.member, role);
            #[cfg(test)]
            let cancelled = if state.unnamed_cancellations {
                Vec::new()
            } else {
                cancelled
            };
            row.member.role = role.into();
            Move {
                row: row.clone(),
                cancelled,
            }
        })
    };
    Ok(Some(RoleChange {
        index,
        writer,
        cid: cid.into(),
        revision,
        rows,
        audience: command::roster(c, cid)?,
    }))
}
/// Whether this role change ends the member's right to manage. The creator
/// manages whatever their role says.
pub(super) fn stands_down(creator: Option<&String>, before: &MemberView, role: &str) -> bool {
    before.role == Role::MANAGER && role != Role::MANAGER && creator != Some(&before.identity_id)
}
/// The open invitations this role change cancels, in the order they were sent.
fn ends(room: &Room, before: &MemberView, role: &str) -> Vec<String> {
    let creator = room.parent.as_ref().and_then(|p| p.creator.as_ref());
    if !stands_down(creator, before, role) {
        return Vec::new();
    }
    let sent = |id: &&String| {
        room.invites
            .get(*id)
            .is_some_and(|v| v.inviter == before.identity_id)
    };
    room.pending.values().filter(sent).cloned().collect()
}
impl Notice {
    fn fact(self, writer: &Durable, original: &Fact) -> Result<Fact> {
        let bytes = serde_json::to_vec(&("role-default/v1", &self)).map_err(storage)?;
        let seal = writer
            .ids()
            .close_witness(&writer.installation_id(), &bytes);
        let mut fact = original.clone();
        fact.subject_kind = SUBJECT_ROLE_CHANGE;
        fact.deliveries = self.audience.iter().map(Address::delivery).collect();
        fact.revision = Some(i64::try_from(self.revision).map_err(storage)?);
        fact.phase = Phase::Immediate {
            mutation_id: format!("topology_role_{}", hex::encode(Sha256::digest(&bytes))),
            digest: Sha256::digest(&bytes).into(),
        };
        fact.body = serde_json::to_vec(&Signed { notice: self, seal }).map_err(storage)?;
        Ok(fact)
    }
}
pub(super) fn apply(state: &mut State, cid: &str, revision: u64, rows: [Move; 2]) -> Result<()> {
    for Move { row, .. } in &rows {
        if row.member.conversation_id != cid {
            return Err(Error::storage());
        }
        state.bind_participant(&row.member)?;
    }
    let room = state.rooms.entry(cid.into()).or_default();
    let mut withdrawn = Vec::new();
    for Move { row, cancelled } in rows {
        if let Some(old) = room.members.get(&row.member.identity_id) {
            if !old.member.active
                || old.member.participant_id != row.member.participant_id
                || old.member.membership_epoch != row.member.membership_epoch
            {
                return Err(Error::storage());
            }
            if !cancelled.is_empty() {
                if cancelled != ends(room, &old.member, &row.member.role) {
                    return Err(Error::storage());
                }
                withdrawn.extend(invitation_rule::withdraw(room, &cancelled, revision)?);
            }
        } else if !cancelled.is_empty() {
            return Err(Error::storage());
        }
        room.members.insert(row.member.identity_id.clone(), row);
    }
    room.advances = room.advances.checked_add(1).ok_or_else(Error::storage)?;
    for invite in withdrawn {
        state.install_invite(cid, invite)?;
    }
    Ok(())
}
impl RoleChange {
    pub(crate) fn events(&self, original: &Fact) -> Result<Vec<Fact>> {
        self.rows
            .iter()
            .enumerate()
            .map(|(ordinal, Move { row, cancelled })| {
                Notice {
                    cid: self.cid.clone(),
                    revision: self.revision,
                    ordinal: ordinal as u8,
                    movement: Sha256::digest(&original.body).into(),
                    row: row.clone(),
                    audience: self.audience.clone(),
                    cancelled: cancelled.clone(),
                }
                .fact(&self.writer, original)
            })
            .collect()
    }
    pub(crate) fn commit(self) -> Result<()> {
        let mut state = self.index.0.write().map_err(storage)?;
        apply(&mut state, &self.cid, self.revision, self.rows)
    }
}
#[derive(Default)]
pub(super) struct Replay(Option<Pending>);
struct Pending {
    next: i64,
    original: Fact,
    cid: String,
    handoff: ConfirmedHandoff,
    first: Option<Notice>,
}
impl Replay {
    pub(super) fn complete(&self) -> Result<()> {
        if self.0.is_some() {
            return Err(Error::storage());
        }
        Ok(())
    }
    pub(super) fn observe(
        &mut self,
        entry: &Entry,
        writer: &Durable,
        state: &mut State,
    ) -> Result<()> {
        if entry.fact.subject_kind != SUBJECT_ROLE_CHANGE {
            self.complete()?;
            if entry.fact.subject_kind != 7 {
                return Ok(());
            }
            #[derive(Deserialize)]
            struct Movement {
                effect: crate::ConfirmedTopology,
            }
            let Phase::Immediate { mutation_id, .. } = &entry.fact.phase else {
                return Ok(());
            };
            if !mutation_id.starts_with("topology_") {
                return Ok(());
            }
            let Ok(movement) = serde_json::from_slice::<Movement>(&entry.fact.body) else {
                return Ok(());
            };
            let effect = movement.effect;
            let Some(handoff) = effect.handoff.filter(|x| x.conversation_revision.is_some()) else {
                return Ok(());
            };
            let control = effect.control.ok_or_else(Error::storage)?;
            if control.action != "session.handoff" {
                return Err(Error::storage());
            }
            self.0 = Some(Pending {
                next: entry
                    .seq
                    .checked_add(if control.preparing { 3 } else { 2 })
                    .ok_or_else(Error::storage)?,
                original: entry.fact.clone(),
                cid: effect.conversation,
                handoff,
                first: None,
            });
            return Ok(());
        }
        let mut pending = self.0.take().ok_or_else(Error::storage)?;
        let signed: Signed = serde_json::from_slice(&entry.fact.body).map_err(storage)?;
        let n = signed.notice;
        let (participant, epoch, role) = if pending.first.is_none() {
            (
                &pending.handoff.outgoing,
                pending.handoff.prior_epoch,
                "observer",
            )
        } else {
            (
                &pending.handoff.incoming,
                pending.handoff.epoch,
                pending.handoff.role.as_str(),
            )
        };
        let m = &n.row.member;
        if pending.next != entry.seq
            || n.cid != pending.cid
            || Some(n.revision) != pending.handoff.conversation_revision
            || n.ordinal != u8::from(pending.first.is_some())
            || n.movement != <[u8; 32]>::from(Sha256::digest(&pending.original.body))
            || &m.participant_id != participant
            || m.membership_epoch != epoch
            || !m.active
            || m.role != role
            || m.conversation_id != pending.cid
            || !n.audience.iter().any(|a| a.matches(m))
        {
            return Err(Error::storage());
        }
        if n.clone().fact(writer, &pending.original)? != entry.fact {
            return Err(Error::storage());
        }
        if let Some(first) = pending.first.take() {
            if n.audience != first.audience {
                return Err(Error::storage());
            }
            let revision = n.revision;
            let rows = [first, n].map(|n| Move {
                row: n.row,
                cancelled: n.cancelled,
            });
            apply(state, &pending.cid, revision, rows)?;
        } else {
            pending.first = Some(n);
            pending.next = pending.next.checked_add(1).ok_or_else(Error::storage)?;
            self.0 = Some(pending);
        }
        Ok(())
    }
}
