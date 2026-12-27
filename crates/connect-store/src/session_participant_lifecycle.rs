//! Actual public readiness enters an appearance; last terminal route or explicit
//! departure leaves it. Pending/replacement Connections preserve the appearance.
use crate::session_lifecycle::delivery::Delivery;
use crate::{Actor, AuthorityScope, PeerAuthorityGuard, PeerCommand, Store};
use connect_protocol::{
    events::JournalData,
    membership::{ContentKind, MemberView},
    session_control::SessionView,
    Error, Result,
};
use rusqlite::Connection;

pub(crate) fn fields(data: &JournalData) -> Result<(&str, &SessionView, &str, u64, &str)> {
    match data {
        JournalData::SessionParticipantJoined(v) => Ok((
            &v.fact_id,
            &v.session,
            &v.participant.participant_id,
            v.membership_epoch,
            "session_participant_joined",
        )),
        JournalData::SessionParticipantLeft(v) => Ok((
            &v.fact_id,
            &v.session,
            &v.participant_id,
            v.membership_epoch,
            "session_participant_left",
        )),
        _ => Err(Error::storage()),
    }
}
impl Store {
    pub const LIFECYCLE_PAGE_SIZE: usize = 16;
}

/// Adapter operation receipts no longer write a second copy of Session
/// appearances in the SQL Unit. Wake the owning shard only after commit.
pub(crate) fn reconcile_is_unchanged(_c: &Connection, store: &Store, sid: &str) -> Result<bool> {
    #[cfg(test)]
    if WITHOUT_OWNER.get() {
        return Ok(false);
    }
    let owner = store.require_runtime_owner()?;
    Ok(owner.current()
        && !sid.is_empty()
        && owner
            .session_media
            .get()
            .and_then(std::sync::Weak::upgrade)
            .is_some())
}

#[cfg(test)]
thread_local! {
    static WITHOUT_OWNER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
/// Run `work` as if the Session owner had already stopped. A test host is also
/// held by the handlers it installed, so dropping it does not stop it.
#[cfg(test)]
pub(crate) fn without_session_owner_for_test<T>(work: impl FnOnce() -> T) -> T {
    WITHOUT_OWNER.set(true);
    let result = work();
    WITHOUT_OWNER.set(false);
    result
}

pub(crate) fn reconcile(
    _c: &Connection,
    store: &Store,
    _cid: &str,
    sid: &str,
    _reason: Option<(&str, &str)>,
) -> Result<()> {
    store.authority_writer_boundary.schedule_session(sid)
}
fn stored(
    c: &Connection,
    cid: &str,
    sid: &str,
    id: &str,
) -> Result<(JournalData, Vec<MemberView>)> {
    let (data, members) = crate::session_media::event(c, cid, sid, id)?;
    let (fact, session, ..) = fields(&data)?;
    if fact != id || session.id != sid || session.conversation_id != cid {
        return Err(Error::forbidden());
    }
    Ok((data, members))
}
fn checked(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    id: &str,
    live: bool,
) -> Result<(JournalData, Vec<MemberView>)> {
    actor.require("session_get")?;
    crate::audience::require_original(c, actor, cid, ContentKind::Session, sid)?;
    let (data, members) = stored(c, cid, sid, id)?;
    let (_, _, pid, epoch, kind) = fields(&data)?;
    let own = crate::audience::member(c, &actor.identity_id, cid, true)?;
    if !members.iter().any(|m| {
        m.identity_id == actor.identity_id
            && m.participant_id == own.participant_id
            && m.membership_epoch == own.membership_epoch
    }) || members
        .iter()
        .any(|m| !actor.permits_recipient(&m.identity_id))
    {
        return Err(Error::forbidden());
    }
    if let JournalData::SessionParticipantJoined(v) = &data {
        if !crate::connection_control::private_consultation::visible(c, actor, &v.via_connection)? {
            return Err(Error::forbidden());
        }
    }
    if live {
        let owner = crate::authority_facts::active_owner(c).ok_or_else(Error::forbidden)?;
        let media = owner
            .session_media
            .get()
            .and_then(std::sync::Weak::upgrade)
            .ok_or_else(Error::forbidden)?;
        let current = media.joined(sid, pid, epoch) == (kind == "session_participant_joined");
        if !current {
            return Err(Error::forbidden());
        }
        if kind == "session_participant_joined"
            && !matches!(
                crate::session_control::view(c, cid, sid)?.state.as_str(),
                "accepted" | "ready" | "active"
            )
        {
            return Err(Error::forbidden());
        }
    }
    Ok((data, members))
}
pub(crate) fn read(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    id: &str,
    live: bool,
) -> Result<JournalData> {
    checked(c, actor, cid, sid, id, live).map(|(fact, _)| fact)
}
fn delivery(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    id: &str,
) -> Result<Delivery<JournalData>> {
    let (fact, members) = checked(c, actor, cid, sid, id, true)?;
    Delivery::checked(
        c,
        actor,
        cid,
        fact,
        members.iter().map(|m| m.identity_id.as_str()),
    )
}
pub(crate) fn scopes(
    c: &Connection,
    actor: &Actor,
    cid: &str,
    sid: &str,
    id: &str,
) -> Result<Vec<AuthorityScope>> {
    delivery(c, actor, cid, sid, id).map(Delivery::scopes)
}
impl Store {
    pub fn session_participant_fact_with_peer(
        &self,
        credential: &str,
        proof: &PeerAuthorityGuard,
    ) -> Result<JournalData> {
        let PeerCommand::SessionParticipantFactRead {
            conversation_id,
            session_id,
            fact_id,
        } = &proof.request.command
        else {
            return Err(Error::forbidden());
        };
        let c = self.connection()?;
        self.require_peer_source(&c, proof, credential)?;
        let actor = crate::identity::actor_from_connection(&c, credential)?;
        delivery(&c, &actor, conversation_id, session_id, fact_id)?.release(self, proof)
    }
}
