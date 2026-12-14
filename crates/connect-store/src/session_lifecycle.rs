//! Durable Session activation from verified public Connection observations.
use crate::{Actor, AuthorityScope, PeerAuthorityGuard, PeerCommand, Store};
use connect_protocol::{
    events::{SessionActiveConnection, SessionStarted},
    membership::{ContentKind, MemberView},
    Error, Result,
};
use rusqlite::Connection;
pub(crate) mod delivery;
use delivery::Delivery;
mod offer;
pub(crate) use offer::{Capture, Offered};
mod readiness;
pub(crate) use readiness::{ReadyConnection, ReadyOrigin};

pub(crate) fn stored(
    c: &Connection,
    cid: &str,
    sid: &str,
) -> Result<(SessionStarted, Vec<MemberView>)> {
    let (event, audience) = crate::session_media::event(c, cid, sid, "started")?;
    let connect_protocol::events::JournalData::SessionStarted(started) = event else {
        return Err(Error::forbidden());
    };
    if started.session.conversation_id != cid || started.session.id != sid {
        return Err(Error::forbidden());
    }
    Ok((started, audience))
}
fn checked(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    live: bool,
) -> Result<(SessionStarted, Vec<MemberView>)> {
    actor.require("session_get")?;
    crate::audience::require_original(c, actor, cid, ContentKind::Session, sid)?;
    let (fact, audience) = stored(c, cid, sid)?;
    let own = crate::audience::member(c, &actor.identity_id, cid, true)?;
    if !audience.iter().any(|m| {
        m.identity_id == actor.identity_id
            && m.participant_id == own.participant_id
            && m.membership_epoch == own.membership_epoch
    }) || audience
        .iter()
        .any(|m| !actor.permits_recipient(&m.identity_id))
        || (live && crate::session_control::view(c, cid, sid)?.state != "active")
    {
        return Err(Error::forbidden());
    }
    for n in &fact.active_connections {
        if !crate::connection_control::private_consultation::visible(c, actor, &n.connid)? {
            return Err(Error::forbidden());
        }
    }
    Ok((fact, audience))
}
pub(crate) fn read(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    live: bool,
) -> Result<SessionStarted> {
    checked(c, actor, cid, sid, live).map(|(fact, _)| fact)
}
fn delivery(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
) -> Result<Delivery<SessionStarted>> {
    let (fact, audience) = checked(c, actor, cid, sid, true)?;
    Delivery::checked(
        c,
        actor,
        cid,
        fact,
        audience.iter().map(|m| m.identity_id.as_str()),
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
    /// Trusted hint template only; actual route delivery authorizes independently.
    pub fn session_started_template(
        &self,
        cid: &str,
        sid: &str,
    ) -> Result<(SessionStarted, Vec<String>)> {
        self.require_runtime_owner()?;
        let c = self.connection()?;
        let (fact, audience) = stored(&c, cid, sid)?;
        Ok((fact, audience.into_iter().map(|m| m.identity_id).collect()))
    }
    pub fn session_started_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<SessionStarted> {
        let PeerCommand::SessionStartedRead {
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
