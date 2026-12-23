//! The signed reads that deliver a Session's original start and end. The
//! Session owner holds both facts; the Store decides who may read them.
use super::membership::{change, rejoin, revoke};
use super::*;
use connect_protocol::events::{
    JournalData, SessionActiveConnection, SessionEnded, SessionStarted,
};
use connect_protocol::membership::MemberView;
use std::sync::Mutex;

type Fact = (JournalData, Vec<MemberView>);

/// The Session owner's committed facts, as its journal would return them.
#[derive(Default)]
struct Journal {
    started: Mutex<Option<Fact>>,
    ended: Mutex<Option<Fact>>,
}
impl crate::RuntimeSessionMedia for Journal {
    fn event(&self, _: &str, id: &str) -> Option<Fact> {
        match id {
            "started" => self.started.lock().unwrap().clone(),
            "ended" => self.ended.lock().unwrap().clone(),
            _ => None,
        }
    }
    fn status(&self, _: &str) -> Option<crate::RuntimeSessionStatus> {
        None
    }
    fn subjects(&self, _: &str, _: usize) -> Vec<String> {
        Vec::new()
    }
    fn wake(&self, _: &str) {}
    fn connected(&self, _: &str, _: crate::RuntimeTelephoneFlow) -> Result<()> {
        Err(connect_protocol::Error::forbidden())
    }
    fn retired(&self, _: &str, _: &str, _: u64) {}
    fn joined(&self, _: &str, _: &str, _: u64) -> bool {
        false
    }
    fn snapshot_ready(&self, _: &str) -> bool {
        true
    }
    fn journal(
        &self,
        _: i64,
        _: i64,
        _: &[u8],
        _: &crate::Actor,
        _: &str,
        _: u64,
    ) -> Result<Option<(String, JournalData, Option<String>)>> {
        Ok(None)
    }
}

struct Room {
    f: Fixture,
    original: RuntimeReplacement,
    journal: Arc<Journal>,
    /// Everyone who was in the Session, at the epoch the fact names.
    audience: Vec<MemberView>,
}
fn room() -> Room {
    let (f, original) = setup();
    let journal = Arc::new(Journal::default());
    let media: Arc<dyn crate::RuntimeSessionMedia> = journal.clone();
    f.store
        .install_runtime_media(Arc::downgrade(&media))
        .unwrap();
    let audience = f
        .store
        .membership_snapshot(&f.user, &original.conversation)
        .unwrap()
        .participants;
    assert_eq!(audience.len(), 2);
    Room {
        f,
        original,
        journal,
        audience,
    }
}
impl Room {
    fn started(&self) -> SessionStarted {
        SessionStarted {
            session: roster(&self.f, &self.original, 1).session,
            started_at: 7,
            participants_present: self
                .audience
                .iter()
                .map(|m| m.participant_id.clone())
                .collect(),
            active_connections: self
                .audience
                .iter()
                .map(|m| SessionActiveConnection {
                    connid: format!("connection-{}", m.participant_id),
                    participant_id: m.participant_id.clone(),
                    transport: "quic".into(),
                })
                .collect(),
            negotiated_capabilities: serde_json::json!({"audio":["opus"]}),
        }
    }
    fn ended(&self) -> SessionEnded {
        SessionEnded {
            session: ended_roster(self, 2).session,
            by_participant: None,
            by_membership_epoch: None,
            reason_code: 408,
            reason: "reconnect-grace-expired".into(),
            ended_at: 9,
        }
    }
    fn record_started(&self, fact: &SessionStarted, audience: &[MemberView]) {
        *self.journal.started.lock().unwrap() =
            Some((JournalData::SessionStarted(fact.clone()), audience.to_vec()));
    }
    fn record_ended(&self, fact: &SessionEnded, audience: &[MemberView]) {
        *self.journal.ended.lock().unwrap() =
            Some((JournalData::SessionEnded(fact.clone()), audience.to_vec()));
    }
    fn request(&self, command: PeerCommand) -> PeerAuthorityRequest {
        let mut request = self.f.request.clone();
        request.command = command;
        request
    }
    fn read_started(&self) -> Result<SessionStarted> {
        let proof = self
            .f
            .admit(&self.request(PeerCommand::SessionStartedRead {
                conversation_id: self.original.conversation.clone(),
                session_id: self.original.session.clone(),
            }))?;
        self.f.store.session_started_with_peer(&self.f.user, &proof)
    }
    fn read_ended(&self) -> Result<SessionEnded> {
        let proof = self.f.admit(&self.request(PeerCommand::SessionEndedRead {
            conversation_id: self.original.conversation.clone(),
            session_id: self.original.session.clone(),
        }))?;
        self.f.store.session_ended_with_peer(&self.f.user, &proof)
    }
    /// Whom the reader's credential may still address.
    fn recipients(&self, allowed: &[&str]) {
        let mut scope = self.f.store.revalidate(&self.f.user).unwrap().scope;
        scope.recipients = allowed.iter().map(|id| (*id).to_owned()).collect();
        self.f
            .store
            .observe_credential_for_test(&self.f.identity, &self.f.user, Some(scope), None);
    }
    fn end(&self, revision: u64) {
        self.f
            .store
            .publish_runtime_roster(ended_roster(self, revision))
            .unwrap();
    }
    fn readmit(&self) {
        change(&self.f, &self.original, |held| {
            revoke(&self.f, held, &self.original)
        });
        rejoin(&self.f, &self.original);
    }
}
fn ended_roster(room: &Room, revision: u64) -> crate::RuntimeRoster {
    let mut ended = roster(&room.f, &room.original, revision);
    ended.session.state = "ended".into();
    ended.session.ended_reason = Some("completed".into());
    for entry in &mut ended.members {
        entry.state = "left".into();
    }
    ended
}
fn refused<T: std::fmt::Debug>(read: Result<T>) {
    assert_eq!(read.unwrap_err().code, "forbidden");
}

#[test]
fn a_started_read_returns_the_original_while_the_session_is_active() {
    let room = room();
    refused(room.read_started());
    let fact = room.started();
    room.record_started(&fact, &room.audience);
    assert_eq!(room.read_started().unwrap(), fact);
    let (template, people) = room
        .f
        .store
        .session_started_template(&room.original.conversation, &room.original.session)
        .unwrap();
    assert_eq!(template, fact);
    assert_eq!(people.len(), 2);

    // Later topology does not rewrite the original.
    let mut later = roster(&room.f, &room.original, 2);
    later.session.media.push("video".into());
    room.f.store.publish_runtime_roster(later).unwrap();
    assert_eq!(room.read_started().unwrap(), fact);

    // A fact of another Session or Conversation is no answer to this read.
    let mut other = fact.clone();
    other.session.id = "another-session".into();
    room.record_started(&other, &room.audience);
    refused(room.read_started());
    let mut other = fact.clone();
    other.session.conversation_id = "another-conversation".into();
    room.record_started(&other, &room.audience);
    refused(room.read_started());
    let mut outsider = room.audience.clone();
    outsider[0].conversation_id = "another-conversation".into();
    room.record_started(&fact, &outsider);
    refused(room.read_started());
    room.record_started(&fact, &room.audience);
    assert_eq!(room.read_started().unwrap(), fact);

    // The end closes the read, not the original.
    room.end(3);
    refused(room.read_started());
    assert_eq!(
        room.f
            .store
            .session_started_template(&room.original.conversation, &room.original.session)
            .unwrap()
            .0,
        fact
    );
}

#[test]
fn a_started_read_needs_the_captured_appearance_and_every_recipient() {
    let room = room();
    let fact = room.started();
    room.record_started(&fact, &room.audience);
    room.recipients(&[&room.f.identity]);
    refused(room.read_started());
    room.recipients(&["*"]);
    assert_eq!(room.read_started().unwrap(), fact);

    let others: Vec<_> = room
        .audience
        .iter()
        .filter(|m| m.identity_id != room.f.identity)
        .cloned()
        .collect();
    room.record_started(&fact, &others);
    refused(room.read_started());

    // Coming back is a new appearance; the earlier start was not its own.
    room.record_started(&fact, &room.audience);
    room.readmit();
    refused(room.read_started());
    let mut current = room.audience.clone();
    for member in &mut current {
        if member.identity_id == room.f.identity {
            member.membership_epoch += 1;
        }
    }
    room.record_started(&fact, &current);
    assert_eq!(room.read_started().unwrap(), fact);
}

#[test]
fn an_ended_read_returns_the_original_reason_to_its_captured_recipients_only() {
    let room = room();
    let fact = room.ended();
    room.record_ended(&fact, &room.audience);
    // The Session is still active.
    refused(room.read_ended());
    room.end(2);
    let read = room.read_ended().unwrap();
    assert_eq!(read, fact);
    assert_eq!(read.reason, "reconnect-grace-expired");
    assert_eq!(read.reason_code, 408);
    assert!(read.by_participant.is_none());

    let mut other = fact.clone();
    other.session.id = "another-session".into();
    room.record_ended(&other, &room.audience);
    refused(room.read_ended());
    room.record_ended(&fact, &room.audience);

    room.recipients(&[&room.f.identity]);
    refused(room.read_ended());
    room.recipients(&["*"]);
    assert_eq!(room.read_ended().unwrap(), fact);
}

#[test]
fn an_ended_read_refuses_a_readmitted_person_the_end_of_an_earlier_appearance() {
    let room = room();
    let fact = room.ended();
    room.readmit();
    room.end(3);
    room.record_ended(&fact, &room.audience);
    refused(room.read_ended());
    let mut current = room.audience.clone();
    for member in &mut current {
        if member.identity_id == room.f.identity {
            member.membership_epoch += 1;
        }
    }
    room.record_ended(&fact, &current);
    assert_eq!(room.read_ended().unwrap(), fact);
}
