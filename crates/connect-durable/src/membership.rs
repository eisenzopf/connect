//! One worker owns the mutable membership directory. Each decision contributes
//! a sealed fact to its job. The same reducer validates the ordered restart
//! stream. Provisional changes have an exact savepoint inverse.
use crate::blocks;
use crate::check::{self, now_ms};
use crate::codes::{InvitationState, KeyKind, Role};
use crate::keys::{ConversationKey, InvitationKey, Keys, PrincipalKey, SessionKey, TenantKey};
use crate::session_journal::{Entry, Fact, Phase, SUBJECT_DIRECTORY};
use crate::worker::Undo;
use crate::worker::{State, Tx};
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

/// Most active members a loaded conversation holds.
pub const MAX_MEMBERS: usize = 256;
/// Most member records (active and departed) a load reads.
pub const MAX_MEMBER_RECORDS: usize = 1024;
/// Most pending, unexpired invitations a load reads.
pub const MAX_PENDING_INVITATIONS: usize = 256;

/// The member and principal a membership write names, and the revision
/// the owner decided on.
#[derive(Clone, Copy, Debug)]
pub struct MemberWrite {
    pub conversation: ConversationKey,
    pub principal: PrincipalKey,
    pub base_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Member {
    pub principal: PrincipalKey,
    pub role: Role,
    pub epoch: u64,
    pub active: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Invitation {
    pub key: InvitationKey,
    pub principal: PrincipalKey,
    pub role: Role,
    pub expires_at: i64,
}

/// One conversation's durable membership, as the owner loads it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub conversation: ConversationKey,
    pub tenant: TenantKey,
    pub revision: u64,
    pub members: Vec<Member>,
    /// Pending and unexpired at load time.
    pub invitations: Vec<Invitation>,
}

#[derive(Default)]
pub(crate) struct Directory {
    rooms: HashMap<ConversationKey, Room>,
    sessions: HashMap<SessionKey, ConversationKey>,
    last_invite: i64,
}

struct Room {
    tenant: TenantKey,
    revision: u64,
    members: BTreeMap<PrincipalKey, Member>,
    pending: BTreeMap<InvitationKey, Invitation>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[derive(Clone, Copy)]
enum Change {
    Create,
    Bind(SessionKey),
    Admit(PrincipalKey, Role, u64),
    Depart(PrincipalKey),
    Role(PrincipalKey, Role),
    Invite(PrincipalKey, InvitationKey, Role, i64),
    Close(PrincipalKey, InvitationKey, InvitationState),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Delta {
    conversation: ConversationKey,
    tenant: TenantKey,
    base: u64,
    change: Change,
}

pub(crate) enum Prior {
    Room(ConversationKey),
    Session(SessionKey),
    Member(ConversationKey, PrincipalKey, Option<Member>),
    Issue(ConversationKey, InvitationKey),
    Close(ConversationKey, Invitation),
}

pub(crate) fn bytes(value: &impl Serialize) -> Result<Vec<u8>> {
    let mut object = serde_json::to_value(value).map_err(|_| Error::Storage)?;
    object.sort_all_objects();
    serde_json::to_vec(&object).map_err(|_| Error::Storage)
}

impl Delta {
    fn fact(
        &self,
        ids: &crate::IdCodec,
        installation: &[u8; 16],
        seq: i64,
        at: i64,
    ) -> Result<Fact> {
        let body = bytes(self)?;
        let digest = ids.close_witness(installation, &bytes(&("directory/v1", seq, at, self))?);
        let (session_k, revision) = match self.change {
            Change::Create => (None, 0),
            Change::Bind(session) => (Some(session.get()), self.base),
            _ => (None, self.base.checked_add(1).ok_or(Error::Storage)?),
        };
        Ok(Fact {
            tenant_k: self.tenant.get(),
            conversation_k: Some(self.conversation.get()),
            session_k,
            subject_kind: SUBJECT_DIRECTORY,
            subject_k: self.conversation.get(),
            actor_k: 0, // Private installation decision, never a public principal.
            revision: Some(check::to_i64(revision, "directory revision")?),
            occurred_ms: at,
            phase: Phase::Immediate {
                mutation_id: format!("\u{3}{seq}"),
                digest,
            },
            body,
            deliveries: Vec::new(),
        })
    }
}

impl Directory {
    pub(crate) fn undo(&mut self, prior: Prior) {
        match prior {
            Prior::Room(key) => {
                self.rooms.remove(&key);
            }
            Prior::Session(key) => {
                self.sessions.remove(&key);
            }
            Prior::Member(key, id, old) => {
                if let Some(room) = self.rooms.get_mut(&key) {
                    room.revision -= 1;
                    if let Some(member) = old {
                        room.members.insert(id, member);
                    } else {
                        room.members.remove(&id);
                    }
                }
            }
            Prior::Issue(key, id) => {
                if let Some(room) = self.rooms.get_mut(&key) {
                    room.revision -= 1;
                    room.pending.remove(&id);
                    self.last_invite -= 1;
                }
            }
            Prior::Close(key, invite) => {
                if let Some(room) = self.rooms.get_mut(&key) {
                    room.revision -= 1;
                    room.pending.insert(invite.key, invite);
                }
            }
        }
    }

    pub(crate) fn restore(
        &mut self,
        entry: &Entry,
        ids: &crate::IdCodec,
        installation: &[u8; 16],
        keys: &mut Keys,
        originals: &crate::originals::Originals,
    ) -> Result<()> {
        let delta: Delta = serde_json::from_slice(&entry.fact.body).map_err(|_| Error::Storage)?;
        if delta.fact(ids, installation, entry.seq, entry.fact.occurred_ms)? != entry.fact {
            return Err(Error::Invalid("directory witness"));
        }
        self.apply(delta, entry.fact.occurred_ms, keys, originals)?;
        keys.invitation = self.last_invite;
        Ok(())
    }

    fn apply(
        &mut self,
        delta: Delta,
        at: i64,
        keys: &Keys,
        originals: &crate::originals::Originals,
    ) -> Result<Prior> {
        let Delta {
            conversation,
            tenant,
            base,
            change,
        } = delta;
        blocks::reserved(
            keys,
            KeyKind::Conversation,
            conversation.get(),
            "conversation key",
        )?;
        check::assigned(tenant.get(), keys.tenant, "tenant key")?;
        let target = match change {
            Change::Create => {
                if base != 0 || self.rooms.contains_key(&conversation) {
                    return Err(Error::Conflict("conversation key is already used"));
                }
                self.rooms.insert(
                    conversation,
                    Room {
                        tenant,
                        revision: 0,
                        members: Default::default(),
                        pending: Default::default(),
                    },
                );
                return Ok(Prior::Room(conversation));
            }
            Change::Bind(key) => {
                blocks::reserved(keys, KeyKind::Session, key.get(), "session key")?;
                let room = self.rooms.get(&conversation).ok_or(Error::NotFound)?;
                if room.tenant != tenant
                    || room.revision != base
                    || self.sessions.contains_key(&key)
                {
                    return Err(Error::Conflict("session key is already used"));
                }
                self.sessions.insert(key, conversation);
                return Ok(Prior::Session(key));
            }
            Change::Admit(p, ..)
            | Change::Role(p, ..)
            | Change::Depart(p)
            | Change::Invite(p, ..)
            | Change::Close(p, ..) => p,
        };
        let room = self.rooms.get_mut(&conversation).ok_or(Error::NotFound)?;
        check::assigned(target.key, keys.principal, "principal key")?;
        if tenant != room.tenant
            || target.tenant() != tenant
            || originals.principals.get(&target.key) != Some(&tenant.get())
        {
            return Err(Error::Forbidden("principal belongs to another tenant"));
        }
        if base != room.revision {
            return Err(Error::Stale {
                current: room.revision,
            });
        }
        let revision = base.checked_add(1).ok_or(Error::Storage)?;
        let prior = match change {
            Change::Create | Change::Bind(_) => return Err(Error::Storage),
            Change::Admit(_, role, epoch) => {
                check::to_i64(epoch, "member epoch")?;
                if epoch == 0 {
                    return Err(Error::Invalid("member epoch"));
                }
                if room
                    .members
                    .get(&target)
                    .is_some_and(|m| m.active || epoch <= m.epoch)
                {
                    return Err(Error::Conflict(
                        "member is active or the epoch is not newer",
                    ));
                }
                let old = room.members.insert(
                    target,
                    Member {
                        principal: target,
                        epoch,
                        role,
                        active: true,
                    },
                );
                Prior::Member(conversation, target, old)
            }
            Change::Depart(_) | Change::Role(_, _) => {
                let member = room
                    .members
                    .get_mut(&target)
                    .filter(|m| m.active)
                    .ok_or(Error::Conflict("member is not active"))?;
                let old = *member;
                if let Change::Role(_, role) = change {
                    member.role = role;
                } else {
                    member.active = false;
                }
                Prior::Member(conversation, target, Some(old))
            }
            Change::Invite(_, key, role, expires_at) => {
                if expires_at <= at || self.last_invite.checked_add(1) != Some(key.get()) {
                    return Err(Error::Invalid("invitation expiry or key"));
                }
                self.last_invite = key.get();
                room.pending.insert(
                    key,
                    Invitation {
                        key,
                        principal: target,
                        role,
                        expires_at,
                    },
                );
                Prior::Issue(conversation, key)
            }
            Change::Close(_, key, state) => {
                if state == InvitationState::Pending {
                    return Err(Error::Invalid("an invitation closes to a final state"));
                }
                check::assigned(key.get(), self.last_invite, "invitation key")?;
                let pending = *room
                    .pending
                    .get(&key)
                    .filter(|i| {
                        i.principal == target
                            && (state != InvitationState::Accepted || i.expires_at > at)
                    })
                    .ok_or(Error::Conflict("invitation is not pending"))?;
                room.pending.remove(&key);
                Prior::Close(conversation, pending)
            }
        };
        room.revision = revision;
        Ok(prior)
    }

    pub(crate) fn roster(
        &self,
        tenant: TenantKey,
        conversation: ConversationKey,
        session: SessionKey,
    ) -> Result<SessionRoster> {
        let room = self
            .rooms
            .get(&conversation)
            .filter(|r| r.tenant == tenant && self.sessions.get(&session) == Some(&conversation))
            .ok_or(Error::Forbidden("no matching Session membership"))?;
        let members: BTreeMap<_, _> = room
            .members
            .iter()
            .filter(|(_, m)| m.active)
            .map(|(id, m)| (*id, m.epoch))
            .collect();
        if members.len() > MAX_MEMBERS || room.members.len() > MAX_MEMBER_RECORDS {
            return Err(Error::Invalid("Session membership bound"));
        }
        Ok(SessionRoster {
            revision: room.revision,
            members,
        })
    }

    pub(crate) fn active(
        &self,
        conversation: ConversationKey,
        session: SessionKey,
        id: PrincipalKey,
        epoch: u64,
    ) -> bool {
        self.sessions.get(&session) == Some(&conversation)
            && self
                .rooms
                .get(&conversation)
                .and_then(|r| r.members.get(&id))
                .is_some_and(|m| m.active && m.epoch == epoch)
    }
}

impl Tx<'_> {
    fn directory_change(&mut self, delta: Delta) -> Result<u64> {
        let seq = self.next_directory_seq()?;
        let at = now_ms();
        let fact = delta.fact(
            self.live.moves.ids.as_ref().ok_or(Error::Storage)?,
            self.installation,
            seq,
            at,
        )?;
        let revision = fact.revision.ok_or(Error::Storage)? as u64;
        let prior =
            match self
                .live
                .moves
                .directory
                .apply(delta, at, self.keys, &self.live.originals)
            {
                Ok(prior) => prior,
                Err(error @ Error::Conflict(_)) => return self.poison(error),
                Err(error) => return Err(error),
            };
        self.undo.push(Undo::Directory(prior));
        self.keys.invitation = self.live.moves.directory.last_invite;
        self.stage_directory_fact(fact)?;
        Ok(revision)
    }

    /// A page boundary does not change a fact's installation sequence.
    pub(crate) fn stage_directory_fact(&mut self, fact: Fact) -> Result<()> {
        if !self.movement.can_fit(&fact) {
            let page = self.movement.take_page();
            if page.is_empty() || !self.movement.can_fit(&fact) {
                return self.poison(Error::Invalid("Session fact budget"));
            }
            if let Err(error) = self.write_batch(&page) {
                return self.poison(error);
            }
        }
        self.movement.push(fact);
        Ok(())
    }

    pub(crate) fn next_directory_seq(&mut self) -> Result<i64> {
        if self.session_appended {
            return self.poison(Error::Conflict("already appended"));
        }
        if self.movement.facts.len() == crate::session_journal::MAX_FACTS {
            let batch = self.movement.take_page();
            if let Err(error) = self.write_batch(&batch) {
                return self.poison(error);
            }
        }
        self.keys
            .session_seq
            .checked_add(1 + self.movement.facts.len() as i64)
            .ok_or(Error::Storage)
    }

    pub fn new_conversation(
        &mut self,
        tenant: TenantKey,
        key: ConversationKey,
    ) -> Result<ConversationKey> {
        self.directory_change(Delta {
            conversation: key,
            tenant,
            base: 0,
            change: Change::Create,
        })?;
        Ok(key)
    }
    pub fn new_session(
        &mut self,
        conversation: ConversationKey,
        key: SessionKey,
    ) -> Result<SessionKey> {
        let room = self
            .live
            .moves
            .directory
            .rooms
            .get(&conversation)
            .ok_or(Error::NotFound)?;
        self.directory_change(Delta {
            conversation,
            tenant: room.tenant,
            base: room.revision,
            change: Change::Bind(key),
        })?;
        Ok(key)
    }
    fn change_member(&mut self, write: MemberWrite, change: Change) -> Result<u64> {
        self.directory_change(Delta {
            conversation: write.conversation,
            tenant: write.principal.tenant(),
            base: write.base_revision,
            change,
        })
    }
    pub fn member_admit(&mut self, w: MemberWrite, role: Role, epoch: u64) -> Result<u64> {
        self.change_member(w, Change::Admit(w.principal, role, epoch))
    }
    pub fn member_depart(&mut self, w: MemberWrite) -> Result<u64> {
        self.change_member(w, Change::Depart(w.principal))
    }
    pub fn member_role(&mut self, w: MemberWrite, role: Role) -> Result<u64> {
        self.change_member(w, Change::Role(w.principal, role))
    }
    pub fn invitation_issue(
        &mut self,
        w: MemberWrite,
        role: Role,
        expires_at: i64,
    ) -> Result<(InvitationKey, u64)> {
        let key = InvitationKey(self.keys.invitation.checked_add(1).ok_or(Error::Storage)?);
        let revision = self.change_member(w, Change::Invite(w.principal, key, role, expires_at))?;
        Ok((key, revision))
    }
    pub fn invitation_close(
        &mut self,
        key: InvitationKey,
        w: MemberWrite,
        state: InvitationState,
    ) -> Result<u64> {
        self.change_member(w, Change::Close(w.principal, key, state))
    }
}

pub(crate) fn load(state: &State, conversation: ConversationKey) -> Result<Snapshot> {
    if state.fenced {
        return Err(Error::Storage);
    }
    blocks::reserved(
        &state.keys,
        KeyKind::Conversation,
        conversation.get(),
        "conversation key",
    )?;
    let room = state
        .live
        .moves
        .directory
        .rooms
        .get(&conversation)
        .ok_or(Error::NotFound)?;
    let now = now_ms();
    let invitations: Vec<_> = room
        .pending
        .values()
        .filter(|i| i.expires_at > now)
        .take(MAX_PENDING_INVITATIONS + 1)
        .copied()
        .collect();
    if room.members.len() > MAX_MEMBER_RECORDS
        || room.members.values().filter(|m| m.active).count() > MAX_MEMBERS
    {
        return Err(Error::Invalid("conversation exceeds the load bounds"));
    }
    if invitations.len() > MAX_PENDING_INVITATIONS {
        return Err(Error::Invalid("conversation exceeds the invitation bounds"));
    }
    Ok(Snapshot {
        conversation,
        tenant: room.tenant,
        revision: room.revision,
        members: room.members.values().copied().collect(),
        invitations,
    })
}

impl crate::Reads<'_> {
    pub fn session_conversation(&self, key: SessionKey) -> Result<Option<ConversationKey>> {
        Ok(self
            .moves
            .ok_or(Error::Storage)?
            .directory
            .sessions
            .get(&key)
            .copied())
    }
    pub fn conversation_tenant(&self, key: ConversationKey) -> Result<Option<TenantKey>> {
        Ok(self
            .moves
            .ok_or(Error::Storage)?
            .directory
            .rooms
            .get(&key)
            .map(|r| r.tenant))
    }
}

pub(crate) struct SessionRoster {
    pub revision: u64,
    pub members: BTreeMap<PrincipalKey, u64>,
}
