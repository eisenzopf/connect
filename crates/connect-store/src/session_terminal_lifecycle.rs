//! Original terminal metadata with captured epochs and fresh delivery authority.
use crate::session_lifecycle::delivery::Delivery;
use crate::{Actor, AuthorityScope, PeerAuthorityGuard, PeerCommand, Store};
use connect_protocol::{events::SessionEnded, membership::ContentKind, Error, Result};
use rusqlite::{params, Connection};

pub(crate) fn stored(
    c: &Connection,
    cid: &str,
    sid: &str,
) -> Result<(SessionEnded, Vec<(String, String, u64)>)> {
    // Keep one copy of the immutable snapshot, independent of audience size.
    // Its NULL participant sorts before all non-null recipient keys. A
    // conversation mismatch must never turn the first audience into a fact.
    let mut query = c
        .prepare_cached(
            "SELECT fact_json,NULL,NULL,NULL FROM session_terminal_facts
         WHERE conversation_id=?1 AND session_id=?2
         UNION ALL
         SELECT NULL,identity_id,participant_id,membership_epoch
         FROM session_terminal_audiences WHERE session_id=?2
         ORDER BY 3,4",
        )
        .map_err(|_| Error::storage())?;
    let mut rows = query
        .query(params![cid, sid])
        .map_err(|_| Error::storage())?;
    let raw: Option<String> = rows
        .next()
        .map_err(|_| Error::storage())?
        .ok_or_else(Error::forbidden)?
        .get(0)
        .map_err(|_| Error::storage())?;
    let fact =
        serde_json::from_str(&raw.ok_or_else(Error::forbidden)?).map_err(|_| Error::storage())?;
    let mut members = Vec::new();
    while let Some(row) = rows.next().map_err(|_| Error::storage())? {
        members.push((
            row.get(1).map_err(|_| Error::storage())?,
            row.get(2).map_err(|_| Error::storage())?,
            row.get(3).map_err(|_| Error::storage())?,
        ));
    }
    Ok((fact, members))
}
fn delivery(c: &Connection, actor: &Actor, cid: &str, sid: &str) -> Result<Delivery<SessionEnded>> {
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
