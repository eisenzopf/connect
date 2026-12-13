//! The only writer of `durable_conversations`, `durable_sessions`,
//! `durable_members` and `durable_invitations`: conversation membership and
//! invitations, the durable records behind the runtime owner's loaded
//! conversation.
//!
//! Conversations and sessions are keyed by runtime-assigned keys
//! ([`crate::blocks`]): a new one is one INSERT of its key row, with no text
//! column and no UNIQUE index, because the external ID is the encoded key.
//!
//! Every membership or invitation write names the conversation `revision`
//! it was decided on (`base_revision`). The writer refuses a stale one with
//! [`Error::Stale`], which the owner uses to fence itself and reload. The
//! check costs no read while the conversation is loaded: the writer keeps
//! the revision of every **live** conversation in memory
//! ([`LiveConversations`], pinned by [`crate::Durable::load_conversation`]
//! and dropped with [`crate::Pin::Conversation`]). A write for a conversation
//! that is not loaded costs one primary-key read of its revision. Each write
//! is the record statement plus one UPDATE raising the revision.
//!
//! Invitation expiry is computed from `expires_at` and never written: a
//! pending invitation past its time is simply not loaded and cannot be
//! accepted. Size limits (256 active members, 1024 member records, 256
//! pending invitations) are the owner's, enforced in memory; the load refuses
//! a conversation beyond them.
use crate::blocks;
use crate::check::{self, now_ms, storage};
use crate::codes::{InvitationState, KeyKind, Role};
use crate::keys::{ConversationKey, InvitationKey, Keys, PrincipalKey, SessionKey, TenantKey};
use crate::worker::{State, Tx, Undo};
use crate::{Error, Result};
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashMap;

/// Most active members a loaded conversation holds.
pub const MAX_MEMBERS: usize = 256;
/// Most member records (active and departed) a load reads.
pub const MAX_MEMBER_RECORDS: usize = 1024;
/// Most pending, unexpired invitations a load reads.
pub const MAX_PENDING_INVITATIONS: usize = 256;

struct LiveConversation {
    tenant: i64,
    revision: u64,
    pins: u32,
}

/// Revisions of loaded conversations. Only pinned entries are present.
#[derive(Default)]
pub(crate) struct LiveConversations {
    map: HashMap<i64, LiveConversation>,
}

impl LiveConversations {
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }
    pub(crate) fn unpin(&mut self, key: i64) {
        if let Some(entry) = self.map.get_mut(&key) {
            entry.pins -= 1;
            if entry.pins == 0 {
                self.map.remove(&key);
            }
        }
    }
    /// The tenant of a loaded conversation.
    pub(crate) fn tenant(&self, key: i64) -> Option<i64> {
        self.map.get(&key).map(|c| c.tenant)
    }
    pub(crate) fn restore(&mut self, key: i64, revision: u64) {
        if let Some(entry) = self.map.get_mut(&key) {
            entry.revision = revision;
        }
    }
}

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

pub(crate) fn seed(c: &Connection, keys: &mut Keys) -> Result<()> {
    let max = |sql: &str| -> Result<i64> {
        c.query_row(sql, [], |r| r.get::<_, Option<i64>>(0))
            .map(|v| v.unwrap_or(0))
            .map_err(storage)
    };
    keys.invitation = max("SELECT max(invite_k) FROM durable_invitations")?;
    Ok(())
}

fn conversation_row(c: &Connection, key: i64) -> Result<Option<(i64, u64)>> {
    c.prepare_cached("SELECT tenant_k,revision FROM durable_conversations WHERE conversation_k=?1")
        .map_err(storage)?
        .query_row([key], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()
        .map_err(storage)
}

impl Tx<'_> {
    /// Rule M1: a new conversation at revision 0, under the key the runtime
    /// took from a reserved block. One INSERT; a reused key is refused.
    pub fn new_conversation(
        &mut self,
        tenant: TenantKey,
        key: ConversationKey,
    ) -> Result<ConversationKey> {
        check::assigned(tenant.0, self.keys.tenant, "tenant key")?;
        blocks::reserved(self.keys, KeyKind::Conversation, key.0, "conversation key")?;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_conversations(conversation_k,tenant_k,revision) VALUES(?1,?2,0)")
            .map_err(storage)?
            .execute(params![key.0, tenant.0]);
        match inserted {
            Ok(1) => {}
            Err(error) if check::is_unique_violation(&error) => {
                return Err(Error::Conflict("conversation key is already used"))
            }
            _ => return Err(Error::Storage),
        }
        self.bytes += 24;
        Ok(key)
    }

    /// Rule M1b: a session opened in a conversation, under the key the
    /// runtime took from a reserved block. One INSERT.
    pub fn new_session(
        &mut self,
        conversation: ConversationKey,
        key: SessionKey,
    ) -> Result<SessionKey> {
        blocks::reserved(
            self.keys,
            KeyKind::Conversation,
            conversation.0,
            "conversation key",
        )?;
        blocks::reserved(self.keys, KeyKind::Session, key.0, "session key")?;
        let inserted = self
            .sql
            .prepare_cached("INSERT INTO durable_sessions(session_k,conversation_k) VALUES(?1,?2)")
            .map_err(storage)?
            .execute(params![key.0, conversation.0]);
        match inserted {
            Ok(1) => {}
            Err(error) if check::is_unique_violation(&error) => {
                return Err(Error::Conflict("session key is already used"))
            }
            _ => return Err(Error::Storage),
        }
        self.bytes += 16;
        Ok(key)
    }

    /// Rule M2: the base revision is current and the principal belongs to
    /// the conversation's tenant. Returns the current revision. No statement
    /// for a loaded conversation; one read otherwise.
    fn base(&mut self, write: &MemberWrite) -> Result<u64> {
        blocks::reserved(
            self.keys,
            KeyKind::Conversation,
            write.conversation.0,
            "conversation key",
        )?;
        check::assigned(write.principal.key, self.keys.principal, "principal key")?;
        let (tenant, current) = match self.live.conversations.map.get(&write.conversation.0) {
            Some(live) => (live.tenant, live.revision),
            None => conversation_row(self.sql, write.conversation.0)?.ok_or(Error::NotFound)?,
        };
        if tenant != write.principal.tenant {
            return Err(Error::Forbidden("principal belongs to another tenant"));
        }
        if current != write.base_revision {
            return Err(Error::Stale { current });
        }
        Ok(current)
    }

    /// Raise the revision after the record statement ran.
    fn bump(&mut self, conversation: ConversationKey, current: u64) -> Result<u64> {
        let next = current + 1;
        let changed = self
            .sql
            .prepare_cached(
                "UPDATE durable_conversations SET revision=?2 WHERE conversation_k=?1 AND revision=?3",
            )
            .map_err(storage)?
            .execute(params![
                conversation.0,
                check::to_i64(next, "revision")?,
                check::to_i64(current, "revision")?
            ]);
        match changed {
            Ok(1) => {}
            _ => return self.poison(Error::Storage),
        }
        if let Some(live) = self.live.conversations.map.get_mut(&conversation.0) {
            live.revision = next;
            self.undo.push(Undo::Revision {
                conversation: conversation.0,
                old: current,
            });
        }
        self.bytes += 16;
        Ok(next)
    }

    /// Rule M3: admit a member (new, or a departed one returning at a newer
    /// epoch). Two statements. Returns the new conversation revision.
    pub fn member_admit(&mut self, write: MemberWrite, role: Role, epoch: u64) -> Result<u64> {
        if epoch == 0 {
            return Err(Error::Invalid("member epoch"));
        }
        let current = self.base(&write)?;
        let changed = self
            .sql
            .prepare_cached("INSERT INTO durable_members(conversation_k,principal_k,role,epoch,active) VALUES(?1,?2,?3,?4,1) ON CONFLICT(conversation_k,principal_k) DO UPDATE SET role=excluded.role,epoch=excluded.epoch,active=1 WHERE durable_members.active=0 AND excluded.epoch>durable_members.epoch")
            .map_err(storage)?
            .execute(params![write.conversation.0, write.principal.key, role, check::to_i64(epoch, "member epoch")?])
            .map_err(storage)?;
        if changed != 1 {
            return Err(Error::Conflict(
                "member is active or the epoch is not newer",
            ));
        }
        self.bytes += 40;
        self.bump(write.conversation, current)
    }

    /// Rule M4: an active member departs. Two statements.
    pub fn member_depart(&mut self, write: MemberWrite) -> Result<u64> {
        let current = self.base(&write)?;
        let changed = self
            .sql
            .prepare_cached("UPDATE durable_members SET active=0 WHERE conversation_k=?1 AND principal_k=?2 AND active=1")
            .map_err(storage)?
            .execute(params![write.conversation.0, write.principal.key])
            .map_err(storage)?;
        if changed != 1 {
            return Err(Error::Conflict("member is not active"));
        }
        self.bump(write.conversation, current)
    }

    /// Rule M5: an active member's role changes. Two statements.
    pub fn member_role(&mut self, write: MemberWrite, role: Role) -> Result<u64> {
        let current = self.base(&write)?;
        let changed = self
            .sql
            .prepare_cached("UPDATE durable_members SET role=?3 WHERE conversation_k=?1 AND principal_k=?2 AND active=1")
            .map_err(storage)?
            .execute(params![write.conversation.0, write.principal.key, role])
            .map_err(storage)?;
        if changed != 1 {
            return Err(Error::Conflict("member is not active"));
        }
        self.bump(write.conversation, current)
    }

    /// Rule M6: issue an invitation, pending until `expires_at`. Two
    /// statements. Returns its key and the new conversation revision.
    pub fn invitation_issue(
        &mut self,
        write: MemberWrite,
        role: Role,
        expires_at: i64,
    ) -> Result<(InvitationKey, u64)> {
        if expires_at <= now_ms() {
            return Err(Error::Invalid("invitation expiry"));
        }
        let current = self.base(&write)?;
        let key = self.keys.invitation + 1;
        self.sql
            .prepare_cached("INSERT INTO durable_invitations(invite_k,conversation_k,principal_k,role,expires_at,state) VALUES(?1,?2,?3,?4,?5,1)")
            .map_err(storage)?
            .execute(params![key, write.conversation.0, write.principal.key, role, expires_at])
            .map_err(storage)?;
        self.keys.invitation = key;
        self.bytes += 48;
        let revision = self.bump(write.conversation, current)?;
        Ok((InvitationKey(key), revision))
    }

    /// Rule M7: close a pending invitation once. Accepting an invitation
    /// past its expiry is refused (expiry is computed, never written). Two
    /// statements.
    pub fn invitation_close(
        &mut self,
        invitation: InvitationKey,
        write: MemberWrite,
        state: InvitationState,
    ) -> Result<u64> {
        if state == InvitationState::Pending {
            return Err(Error::Invalid("an invitation closes to a final state"));
        }
        check::assigned(invitation.0, self.keys.invitation, "invitation key")?;
        let current = self.base(&write)?;
        let changed = self
            .sql
            .prepare_cached("UPDATE durable_invitations SET state=?4 WHERE invite_k=?1 AND conversation_k=?2 AND principal_k=?3 AND state=1 AND (?4<>2 OR expires_at>?5)")
            .map_err(storage)?
            .execute(params![invitation.0, write.conversation.0, write.principal.key, state, now_ms()])
            .map_err(storage)?;
        if changed != 1 {
            return Err(Error::Conflict("invitation is not pending"));
        }
        self.bump(write.conversation, current)
    }
}

/// Rule M8: the load snapshot, one query per table, bounded. Pins the
/// conversation's revision in the live map.
pub(crate) fn load(state: &mut State, conversation: ConversationKey) -> Result<Snapshot> {
    blocks::reserved(
        &state.keys,
        KeyKind::Conversation,
        conversation.0,
        "conversation key",
    )?;
    let c = &state.connection;
    let (tenant, revision) = conversation_row(c, conversation.0)?.ok_or(Error::NotFound)?;
    let records = i64::try_from(MAX_MEMBER_RECORDS + 1).map_err(|_| Error::Storage)?;
    let members: Vec<Member> = c
        .prepare_cached("SELECT principal_k,role,epoch,active FROM durable_members WHERE conversation_k=?1 LIMIT ?2")
        .map_err(storage)?
        .query_map(params![conversation.0, records], |r| {
            Ok(Member {
                principal: PrincipalKey {
                    key: r.get(0)?,
                    tenant,
                },
                role: r.get(1)?,
                epoch: r.get(2)?,
                active: r.get::<_, i64>(3)? != 0,
            })
        })
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)?;
    if members.len() > MAX_MEMBER_RECORDS
        || members.iter().filter(|m| m.active).count() > MAX_MEMBERS
    {
        return Err(Error::Invalid("conversation exceeds the load bounds"));
    }
    let pending = i64::try_from(MAX_PENDING_INVITATIONS + 1).map_err(|_| Error::Storage)?;
    let invitations: Vec<Invitation> = c
        .prepare_cached("SELECT invite_k,principal_k,role,expires_at FROM durable_invitations WHERE conversation_k=?1 AND state=1 AND expires_at>?2 ORDER BY invite_k LIMIT ?3")
        .map_err(storage)?
        .query_map(params![conversation.0, now_ms(), pending], |r| {
            Ok(Invitation {
                key: InvitationKey(r.get(0)?),
                principal: PrincipalKey {
                    key: r.get(1)?,
                    tenant,
                },
                role: r.get(2)?,
                expires_at: r.get(3)?,
            })
        })
        .map_err(storage)?
        .collect::<rusqlite::Result<_>>()
        .map_err(storage)?;
    if invitations.len() > MAX_PENDING_INVITATIONS {
        return Err(Error::Invalid("conversation exceeds the load bounds"));
    }
    state
        .live
        .conversations
        .map
        .entry(conversation.0)
        .or_insert(LiveConversation {
            tenant,
            revision,
            pins: 0,
        })
        .pins += 1;
    Ok(Snapshot {
        conversation,
        tenant: TenantKey(tenant),
        revision,
        members,
        invitations,
    })
}

impl crate::worker::Reads<'_> {
    /// The conversation a session belongs to.
    pub fn session_conversation(&self, session: SessionKey) -> Result<Option<ConversationKey>> {
        self.sql
            .prepare_cached("SELECT conversation_k FROM durable_sessions WHERE session_k=?1")
            .map_err(storage)?
            .query_row([session.0], |r| r.get(0))
            .optional()
            .map(|k| k.map(ConversationKey))
            .map_err(storage)
    }

    /// The tenant a conversation belongs to.
    pub fn conversation_tenant(&self, conversation: ConversationKey) -> Result<Option<TenantKey>> {
        conversation_row(self.sql, conversation.0).map(|row| row.map(|(t, _)| TenantKey(t)))
    }
}
