//! Current membership views and opaque, bounded personal invitation pagination.
use super::*;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
const MAX_PAGE_BYTES: usize = 384 * 1024;
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    purpose: String,
    identity: String,
    credential: String,
    tenant: String,
    scope: String,
    last: i64,
    high: i64,
    expires: i64,
}
fn invalid() -> Error {
    Error::new(
        "invalid-cursor",
        "Membership invitation cursor is not current",
    )
}
fn scope_hash(actor: &Actor) -> Result<String> {
    let mut operations = actor.scope.operations.clone();
    operations.sort();
    operations.dedup();
    let mut recipients = actor.scope.recipients.clone();
    recipients.sort();
    recipients.dedup();
    Ok(hex::encode(Sha256::digest(
        serde_jcs::to_vec(&(operations, recipients)).map_err(|_| Error::storage())?,
    )))
}
fn plan(
    c: &Connection,
    actor: &Actor,
    after: Option<&str>,
    limit: u32,
    store: &Store,
) -> Result<(InvitationPage, Vec<AuthorityScope>)> {
    actor.require("conversation.participant.add")?;
    crate::conversations::page_limit(limit, store.limits.page_size.min(100))?;
    let person = crate::identity::directory::lookup(c, &actor.identity_id)?;
    if person.revoked {
        return Err(Error::forbidden());
    }
    let tenant = person.tenant_id;
    let index = journal::index(c);
    let high = if let Some(index) = &index {
        index.invitation_high()?
    } else {
        c.query_row(
            "SELECT COALESCE(MAX(sequence),0) FROM membership_invitations",
            [],
            |r| r.get(0),
        )
        .map_err(|_| Error::storage())?
    };
    let scope = scope_hash(actor)?;
    let (last, high, expires) = if let Some(value) = after {
        let cursor: Cursor = crate::cursor::open(c, value).map_err(|e| {
            if e.code == "storage-unavailable" {
                e
            } else {
                invalid()
            }
        })?;
        if cursor.purpose != "membership-invitations/1"
            || cursor.identity != actor.identity_id
            || cursor.credential != actor.credential_id
            || cursor.tenant != tenant
            || cursor.scope != scope
            || cursor.expires <= now()
            || cursor.last < 0
            || cursor.last > cursor.high
            || cursor.high > high
        {
            return Err(invalid());
        }
        (cursor.last, cursor.high, cursor.expires)
    } else {
        (0, high, (now() + 30).min(actor.expires_at))
    };
    let at = now();
    let mut statement = if index.is_none() {
        Some(c.prepare("SELECT x.sequence,x.id,x.conversation_id,x.inviter_id FROM membership_invitations x JOIN identities target ON target.id=x.identity_id AND target.tenant_id=x.tenant_id JOIN identities issuer ON issuer.id=x.inviter_id AND issuer.tenant_id=x.tenant_id JOIN conversations v ON v.id=x.conversation_id AND v.tenant_id=x.tenant_id WHERE x.identity_id=?1 AND x.tenant_id=?2 AND x.state='pending' AND x.expires_at>?3 AND x.sequence>?4 AND x.sequence<=?5 AND target.revoked=0 AND issuer.revoked=0 AND v.closed=0 ORDER BY x.sequence").map_err(|_|Error::storage())?)
    } else {
        None
    };
    let mut rows = statement
        .as_mut()
        .map(|st| st.query(params![actor.identity_id, tenant, at, last, high]))
        .transpose()
        .map_err(|_| Error::storage())?;
    let mut scopes = vec![AuthorityScope::identity(
        &actor.identity_id,
        AuthorityMode::Read,
    )?];
    let mut invitations = vec![];
    let mut position = last;
    let mut bytes = 0;
    let mut more = false;
    loop {
        let (sequence, id, cid, issuer) = if let Some(index) = &index {
            let Some(next) =
                index.next_invitation(&actor.identity_id, &tenant, position, high, at)?
            else {
                break;
            };
            let issuer = crate::identity::directory::lookup(c, &next.3)?;
            if issuer.revoked || issuer.tenant_id != tenant {
                position = next.0;
                continue;
            }
            next
        } else {
            let Some(row) = rows
                .as_mut()
                .ok_or_else(Error::storage)?
                .next()
                .map_err(|_| Error::storage())?
            else {
                break;
            };
            (
                row.get(0).map_err(|_| Error::storage())?,
                row.get(1).map_err(|_| Error::storage())?,
                row.get(2).map_err(|_| Error::storage())?,
                row.get(3).map_err(|_| Error::storage())?,
            )
        };
        if crate::session_media::fenced(c, &cid)? {
            position = sequence;
            continue;
        }
        let value = invitation(c, &id, &cid)?;
        let size = serde_json::to_vec(&value)
            .map_err(|_| Error::storage())?
            .len();
        let mut merged = scopes.clone();
        merged.push(AuthorityScope::conversation(&cid, AuthorityMode::Read)?);
        merged.push(AuthorityScope::identity(&issuer, AuthorityMode::Read)?);
        let merged = AuthorityScope::merged(&merged);
        if invitations.len() >= limit as usize || bytes + size > MAX_PAGE_BYTES || merged.is_err() {
            more = true;
            break;
        }
        scopes = merged?;
        position = sequence;
        bytes += size;
        invitations.push(value);
    }
    if more && invitations.is_empty() {
        return Err(Error::new(
            "capacity-exceeded",
            "Invitation page exceeds its response or authority budget",
        ));
    }
    let next = if more {
        Some(crate::cursor::seal(
            c,
            &Cursor {
                purpose: "membership-invitations/1".into(),
                identity: actor.identity_id.clone(),
                credential: actor.credential_id.clone(),
                tenant,
                scope,
                last: position,
                high,
                expires,
            },
        )?)
    } else {
        None
    };
    Ok((InvitationPage { invitations, next }, scopes))
}
impl Store {
    pub fn membership_snapshot(&self, credential: &str, cid: &str) -> Result<MembershipSnapshot> {
        let guard = self.read_authority(
            credential,
            Some(cid),
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
        )?;
        self.membership_snapshot_with_authority(credential, cid, &guard)
    }
    /// Reuse already admitted readers/writers; never reacquire below a queued writer.
    pub fn membership_snapshot_with_authority(
        &self,
        credential: &str,
        cid: &str,
        guard: &std::sync::Arc<crate::AuthorityGuardSet>,
    ) -> Result<MembershipSnapshot> {
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        actor.require("conversation.get")?;
        audience::member(&tx, &actor.identity_id, cid, true)?;
        let scopes =
            crate::authority_admission::conversation_scopes(&tx, cid, AuthorityMode::Read)?;
        if !self.authority_covers(guard, &scopes) {
            return Err(Error::forbidden());
        }
        let mut participants = if let Some(rows) = crate::membership::journal::active(&tx, cid)? {
            rows.into_iter().map(|(m, _)| m).collect::<Vec<_>>()
        } else {
            let identities = crate::authority_facts::all(&tx, "SELECT p.identity_id FROM participants p JOIN identities i ON i.id=p.identity_id AND i.tenant_id=p.tenant_id WHERE p.conversation_id=?1 AND p.active=1 AND i.revoked=0 ORDER BY p.participant_id LIMIT 129", rusqlite::params![cid], |r| r.get::<_, String>(0))?;
            if identities.len() > 128 {
                return Err(Error::new(
                    "capacity-exceeded",
                    "Membership snapshot exceeds participant bound",
                ));
            }
            identities
                .into_iter()
                .map(|id| audience::member(&tx, &id, cid, true))
                .collect::<Result<Vec<_>>>()?
        };
        if participants.len() > 128 {
            return Err(Error::new(
                "capacity-exceeded",
                "Membership snapshot exceeds participant bound",
            ));
        }
        participants.retain(|m| actor.permits_recipient(&m.identity_id));
        participants.sort_by(|a, b| a.participant_id.cmp(&b.participant_id));
        actor_from_connection(&tx, credential)?;
        Ok(MembershipSnapshot {
            conversation_id: cid.into(),
            revision: revision(&tx, cid)?,
            participants,
        })
    }
    pub fn membership_invitations(
        &self,
        credential: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<InvitationPage> {
        let guard = self.stable_authority(
            &AuthorityWait::new(crate::authority_fences::DEFAULT_WAIT),
            || {
                let c = self.connection()?;
                let actor = actor_from_connection(&c, credential)?;
                Ok(plan(&c, &actor, after, limit, self)?.1)
            },
        )?;
        let mut c = self.connection()?;
        let tx = c.transaction().map_err(|_| Error::storage())?;
        let actor = actor_from_connection(&tx, credential)?;
        let (page, scopes) = plan(&tx, &actor, after, limit, self)?;
        if !self.authority_covers(&guard, &scopes) {
            return Err(Error::forbidden());
        }
        actor_from_connection(&tx, credential)?;
        Ok(page)
    }
}
