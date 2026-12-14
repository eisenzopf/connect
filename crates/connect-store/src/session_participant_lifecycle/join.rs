//! Both physical admission paths use the same durable appearance journal.
//! Only a Session-issued attachment carries the original audience and a
//! stable first-observation ID through delayed release and retry.
use super::*;

pub(crate) fn joined(
    c: &Connection,
    store: &Store,
    origin: &NativeMediaOrigin,
    flow: &NativeConnectionFlowFact,
) -> Result<()> {
    observed_join(
        c,
        store,
        origin.conversation_id(),
        origin.session_id(),
        origin.participant_id(),
        origin.membership_epoch(),
        origin.connection_id(),
        flow.observed_at_millis,
    )
}
/// Metadata only, called after current authority and actual ready proof validation.
pub(crate) fn observed_join(
    c: &Connection,
    store: &Store,
    cid: &str,
    sid: &str,
    pid: &str,
    epoch: u64,
    connection: &str,
    at: i64,
) -> Result<()> {
    let Some((subject, participant)) = appearance::join(c, cid, sid, pid, epoch, connection, at)?
    else {
        return Ok(());
    };
    commit_join(c, store, sid, connection, subject, participant, None)
}

pub(crate) fn session_joined(
    c: &Connection,
    store: &Store,
    origin: &NativeMediaOrigin,
    fact: &NativeConnectionFlowFact,
    view: &crate::PeerConnectionProjection,
    audience: &crate::OfferAudience,
    (id, retained): (&str, bool),
) -> Result<()> {
    let sid = origin.session_id();
    let observe = || appearance::session_join(c, origin, view, fact.observed_at_millis);
    let mut candidate = observe()?;
    if candidate.is_none() && !retained {
        // A disconnected generation may have lost its last port before
        // its wake reached the lifecycle worker. Resolve its departure in
        // this transaction. A retry of our own commit retains the same ID.
        let same: bool = c
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM session_connected_presence WHERE session_id=?1
             AND participant_id=?2 AND membership_epoch=?3 AND fact_id=?4)",
                params![sid, origin.participant_id(), origin.membership_epoch(), id],
                |row| row.get(0),
            )
            .map_err(|_| Error::storage())?;
        if !same {
            reconcile(c, store, origin.conversation_id(), sid, None)?;
            candidate = observe()?;
        }
    }
    let Some((subject, participant)) = candidate else {
        return Ok(());
    };
    commit_join(
        c,
        store,
        sid,
        origin.connection_id(),
        subject,
        participant,
        Some((audience, id)),
    )
}

fn commit_join(
    c: &Connection,
    store: &Store,
    sid: &str,
    connection: &str,
    subject: MemberView,
    participant: SessionJoinedParticipant,
    issued: Option<(&crate::OfferAudience, &str)>,
) -> Result<()> {
    let cid = &subject.conversation_id;
    let epoch = subject.membership_epoch;
    c.execute(
        "UPDATE sessions SET state_revision=state_revision+1,updated_at=?2 WHERE id=?1",
        params![sid, crate::now()],
    )
    .map_err(|_| Error::storage())?;
    let data = JournalData::SessionParticipantJoined(SessionParticipantJoined {
        fact_id: issued.map_or_else(
            || format!("spf_{}", uuid::Uuid::new_v4().simple()),
            |(_, id)| id.into(),
        ),
        session: crate::session_control::view(c, cid, sid)?,
        membership_epoch: epoch,
        participant,
        via_connection: connection.into(),
    });
    append(c, store, data, &subject, |member| {
        issued.is_none_or(|(audience, _)| audience.addressed_to(member))
    })
}
