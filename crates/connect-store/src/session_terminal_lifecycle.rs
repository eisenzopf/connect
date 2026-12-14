//! Original terminal metadata with captured epochs and fresh delivery authority.
use crate::session_lifecycle::delivery::Delivery;
use crate::{Actor, AuthorityScope, PeerAuthorityGuard, PeerCommand, Store};
use connect_protocol::{events::SessionEnded, membership::ContentKind, Error, Result};
use rusqlite::Connection;

pub(crate) fn stored(
    c: &Connection,
    cid: &str,
    sid: &str,
) -> Result<(SessionEnded, Vec<(String, String, u64)>)> {
    let (data, members) = crate::session_media::event(c, cid, sid, "ended")?;
    let connect_protocol::events::JournalData::SessionEnded(event) = data else {
        return Err(Error::forbidden());
    };
    if event.session.id != sid || event.session.conversation_id != cid {
        return Err(Error::forbidden());
    }
    Ok((
        event,
        members
            .into_iter()
            .map(|m| (m.identity_id, m.participant_id, m.membership_epoch))
            .collect(),
    ))
}
fn checked(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
) -> Result<(SessionEnded, Vec<(String, String, u64)>)> {
    actor.require("session_get")?;
    crate::audience::require_original(c, actor, cid, ContentKind::Session, sid)?;
    let (fact, members) = stored(c, cid, sid)?;
    let own = crate::audience::member(c, &actor.identity_id, cid, true)?;
    if !members.iter().any(|(id, pid, epoch)| {
        id == &actor.identity_id && pid == &own.participant_id && *epoch == own.membership_epoch
    }) || members
        .iter()
        .any(|(id, _, _)| !actor.permits_recipient(id))
        || crate::session_control::view(c, cid, sid)?.state != "ended"
    {
        return Err(Error::forbidden());
    }
    Ok((fact, members))
}

pub(crate) fn read(c: &Connection, actor: &Actor, cid: &str, sid: &str) -> Result<SessionEnded> {
    checked(c, actor, cid, sid).map(|(event, _)| event)
}

fn delivery(c: &Connection, actor: &Actor, cid: &str, sid: &str) -> Result<Delivery<SessionEnded>> {
    let (fact, members) = checked(c, actor, cid, sid)?;
    Delivery::checked(
        c,
        actor,
        cid,
        fact,
        members.iter().map(|(id, _, _)| id.as_str()),
    )
}
pub(crate) fn scopes(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
) -> Result<Vec<AuthorityScope>> {
    delivery(c, actor, cid, sid).map(Delivery::scopes)
}
impl Store {
    pub fn session_ended_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<SessionEnded> {
        let PeerCommand::SessionEndedRead {
            conversation_id,
            session_id,
        } = &proof.request.command
        else {
            return Err(Error::forbidden());
        };
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        delivery(&c, &actor, conversation_id, session_id)?.release(self, proof)
    }
}
