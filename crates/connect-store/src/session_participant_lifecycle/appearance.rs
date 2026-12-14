//! Reconstruct the one current appearance under the writer's existing grant.
//! Lifecycle metadata cannot promote an allocation into a public connection.
use super::*;
use connect_orchestration::typed::{
    participant_appearance::{Event, GuardValues},
    presence::{appearance, Appearance, AppearanceChange},
};

struct Observation {
    identity: String,
    kind: String,
    role: String,
    name: String,
    participant: String,
    epoch: u64,
    eligible: bool,
    state: Option<String>,
}

pub(super) fn join(
    c: &Connection,
    cid: &str,
    sid: &str,
    pid: &str,
    epoch: u64,
    connection: &str,
    at: i64,
) -> Result<Option<(MemberView, SessionJoinedParticipant)>> {
    // Keep the appearance, attachment and membership checks in one query.
    let observation=c.query_row(
        "SELECT p.identity_id,p.kind,sp.role,COALESCE(i.display_name,i.alias),n.participant_id,n.membership_epoch,
            (sp.state='present' AND p.active=1 AND i.revoked=0 AND n.state IN ('ready','active','held')),a.state
         FROM participants p JOIN identities i ON i.id=p.identity_id
         JOIN session_participants sp ON sp.participant_id=p.participant_id AND sp.membership_epoch=p.membership_epoch
         JOIN connections n ON n.session_id=sp.session_id AND n.id=?4
         LEFT JOIN session_connected_presence a ON a.session_id=sp.session_id
             AND a.participant_id=p.participant_id AND a.membership_epoch=p.membership_epoch
         WHERE sp.session_id=?1 AND p.participant_id=?2 AND p.membership_epoch=?3 AND p.conversation_id=?5",
        params![sid,pid,epoch,connection,cid],|r|Ok(Observation{
            identity:r.get(0)?,kind:r.get(1)?,role:r.get(2)?,name:r.get(3)?,
            participant:r.get(4)?,epoch:r.get(5)?,eligible:r.get(6)?,state:r.get(7)?
        })
    ).optional().map_err(|_|Error::storage())?.ok_or_else(Error::forbidden)?;
    let state = match observation.state.as_deref() {
        None => Appearance::Accepted,
        Some("left") => Appearance::Left,
        Some("joined")
            if observation.participant == pid
                && observation.epoch == epoch
                && observation.eligible =>
        {
            return Ok(None)
        }
        Some("joined") => return Err(Error::forbidden()),
        _ => return Err(Error::storage()),
    };
    let subject = crate::audience::member(c, &observation.identity, cid, true)?;
    let inputs = GuardValues {
        event_custody_matches_fact_custody: observation.participant == pid
            && subject.conversation_id == cid,
        event_binding_matches_fact_binding: observation.epoch == epoch
            && subject.membership_epoch == epoch,
        fact_target_authorized: observation.eligible && subject.participant_id == pid,
        ..Default::default()
    };
    if appearance(state, Event::ConnectionFlowObserved, &inputs) != Ok(AppearanceChange::Joined) {
        return Err(Error::forbidden());
    }
    let joined = SessionJoinedParticipant {
        participant_id: pid.into(),
        identity_id: observation.identity,
        kind: serde_json::from_value(serde_json::json!(observation.kind))
            .map_err(|_| Error::storage())?,
        role: observation.role,
        display_name: observation.name,
        joined_at: at / 1000,
    };
    Ok(Some((subject, joined)))
}

pub(super) fn leave(
    original: JournalData,
    cid: &str,
    sid: &str,
    pid: &str,
    epoch: u64,
    old: &str,
    last: bool,
) -> Result<()> {
    let JournalData::SessionParticipantJoined(previous) = original else {
        return Err(Error::storage());
    };
    let inputs = GuardValues {
        event_custody_matches_fact_custody: previous.fact_id == old
            && previous.session.id == sid
            && previous.session.conversation_id == cid,
        event_binding_matches_fact_binding: previous.participant.participant_id == pid
            && previous.membership_epoch == epoch,
        fact_no_other_eligible_connection: last,
        ..Default::default()
    };
    if appearance(Appearance::Connected, Event::ConnectionEnded, &inputs)
        != Ok(AppearanceChange::Left)
    {
        return Err(Error::storage());
    }
    Ok(())
}
