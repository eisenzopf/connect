//! The Store has already selected one exact durable recipient and epoch.
//! Decode that receipt, independently of whether its live hint was observed.
//! Never advance the caller's cursor past a commit awaiting publication.
use super::*;
use connect_protocol::{Error, Result as ApiResult};

type Decoded = Option<(String, JournalData, Option<String>)>;

pub(super) fn unpublished() -> Error {
    Error::new("unavailable", "Session receipt has not been published")
}

struct Recipient<'a> {
    actor: &'a connect_store::Actor,
    participant: &'a str,
    epoch: u64,
}

impl Recipient<'_> {
    fn current(&self, writer: &Writer, sid: &str, cid: &str) -> ApiResult<bool> {
        let directory = writer.delivery.directory(sid).ok_or_else(unpublished)?;
        if directory.conversation.as_str() != cid {
            return Err(Error::storage());
        }
        if directory.withdrawing.load(MemoryOrder::Acquire) != 0
            || directory.propagation_failed.load(MemoryOrder::Acquire)
        {
            return Err(unpublished());
        }
        match directory.active_member(&self.actor.identity_id) {
            Ok(member) => Ok(member.active
                && member.identity_id == self.actor.identity_id
                && member.participant_id == self.participant
                && member.membership_epoch == self.epoch),
            Err(Refusal::Unavailable) => Err(unpublished()),
            Err(_) => Ok(false),
        }
    }

    fn included(&self, event: &Published) -> bool {
        event.members.iter().any(|member| {
            member.identity == self.actor.identity_id
                && member.participant == self.participant
                && member.epoch == self.epoch
        }) && event
            .members
            .iter()
            .all(|member| self.actor.permits_recipient(&member.identity))
    }

    fn changed(
        &self,
        writer: &Writer,
        sid: String,
        revision: u64,
        identity: &str,
    ) -> ApiResult<Decoded> {
        let view = writer.views.session(&sid).ok_or_else(unpublished)?;
        if view.topology_revision < revision {
            return Err(unpublished());
        }
        if !self.current(writer, &sid, &view.conversation_id)?
            || !self.actor.permits_recipient(identity)
        {
            return Ok(None);
        }
        let data = JournalData::Changed {
            resource_kind: Some("session".into()),
            resource_id: Some(sid.clone()),
        };
        Ok(Some((sid, data, None)))
    }
}

pub(super) fn decode(
    writer: &Writer,
    subject: i64,
    seq: i64,
    body: &[u8],
    actor: &connect_store::Actor,
    participant: &str,
    epoch: u64,
) -> ApiResult<Decoded> {
    if seq <= 0 || epoch == 0 || participant.is_empty() {
        return Err(Error::storage());
    }
    if !actor.permits("session_get") || !actor.permits_recipient(&actor.identity_id) {
        return Ok(None);
    }
    let recipient = Recipient {
        actor,
        participant,
        epoch,
    };
    match subject {
        SUBJECT_LIFECYCLE => {
            let event: Published = serde_json::from_slice(body).map_err(|_| Error::storage())?;
            let session = event.session().map_err(|_| Error::storage())?;
            let sid = session.id.clone();
            let events = writer.delivery.events.get().ok_or_else(unpublished)?;
            if events
                .lock()
                .sessions
                .get(&sid)
                .is_none_or(|live| live.published_through < seq)
            {
                return Err(unpublished());
            }
            if !recipient.current(writer, &sid, &session.conversation_id)?
                || !recipient.included(&event)
            {
                return Ok(None);
            }
            Ok(Some((sid, event.data, None)))
        }
        SUBJECT_SESSION => {
            let command = match serde_json::from_slice::<Body>(body) {
                Ok(command) => command,
                Err(_) => {
                    if let Ok(loss) = serde_json::from_slice::<withdrawal::Withdrawal>(body) {
                        return recipient.changed(
                            writer,
                            loss.session,
                            loss.revision,
                            &loss.identity,
                        );
                    }
                    let movement: topology::Movement =
                        serde_json::from_slice(body).map_err(|_| Error::storage())?;
                    let revision = movement
                        .effect
                        .base
                        .checked_add(1)
                        .ok_or_else(Error::storage)?;
                    if movement.issuer.identity != movement.effect.issuer {
                        return Err(Error::storage());
                    }
                    let sid = movement.effect.session;
                    match (movement.effect.control, movement.receipt) {
                        (Some(control), Some(snapshot)) => {
                            if snapshot.id != sid
                                || snapshot.conversation_id != movement.effect.conversation
                                || snapshot.topology_revision != revision
                            {
                                return Err(Error::storage());
                            }
                            let live = writer.views.session(&sid).ok_or_else(unpublished)?;
                            if live.topology_revision < revision
                                || live.revision < snapshot.revision
                            {
                                return Err(unpublished());
                            }
                            if !recipient.current(writer, &sid, &snapshot.conversation_id)?
                                || !actor.permits_recipient(&movement.issuer.identity)
                            {
                                return Ok(None);
                            }
                            let own = movement.issuer.identity == actor.identity_id
                                && movement.issuer.participant == participant
                                && movement.issuer.epoch == epoch
                                && actor.permits(&control.action);
                            return Ok(Some((
                                sid,
                                JournalData::SessionControl(snapshot),
                                own.then_some(control.operation),
                            )));
                        }
                        (None, None) => {
                            return recipient.changed(
                                writer,
                                sid,
                                revision,
                                &movement.issuer.identity,
                            )
                        }
                        _ => return Err(Error::storage()),
                    }
                }
            };
            let Some((snapshot, operation)) =
                writer
                    .views
                    .journal_snapshot(&command, seq, actor, participant, epoch)?
            else {
                return Ok(None);
            };
            let sid = command.request.session_id;
            if !recipient.current(writer, &sid, &snapshot.conversation_id)? {
                return Ok(None);
            }
            if command.shared.iter().any(|reader| {
                reader.identity == actor.identity_id
                    && reader.participant == participant
                    && reader.epoch == epoch
            }) {
                // A shared reader receives the original public view without
                // issuer metadata or terminal administrative details.
                return Ok(Some((sid, JournalData::SessionControl(snapshot), None)));
            }
            let data = if matches!(command.request.action, Action::End { .. }) {
                let events = writer.delivery.events.get().ok_or_else(unpublished)?;
                let event = events
                    .lock()
                    .sessions
                    .get(&sid)
                    .and_then(|live| live.ended_event.clone())
                    .ok_or_else(unpublished)?;
                if event.session().map_err(|_| Error::storage())? != &snapshot
                    || !matches!(&event.data, JournalData::SessionEnded(_))
                {
                    return Err(Error::storage());
                }
                if !recipient.included(&event) {
                    return Ok(None);
                }
                event.data.clone()
            } else {
                JournalData::SessionControl(snapshot)
            };
            Ok(Some((sid, data, operation)))
        }
        _ => Err(Error::storage()),
    }
}
