//! Somebody who may manage Sessions, and belongs to the Conversation, but has
//! no place in the call (docs/developer/general-sessions.md, `session.cancel`,
//! `session.end` and "Other management actions"). The installed Session owner
//! decides, so only a program with that owner shows what a caller is told.
#![allow(clippy::unwrap_used)]
use connect_protocol::{
    conversations::CreateRequest,
    events::*,
    membership::{MembershipAction, MembershipRequest},
    provisioning::*,
    session_control::*,
    Limits, Operation, Outcome,
};
use connect_store::{Scope, Store};
use serde_json::json;
use std::sync::Arc;

#[path = "support/session_host.rs"]
mod session_host;
use session_host::SessionHost;

const CALL: &str = "main-session";

fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// A host and a guest who talk, and an outsider of the same Conversation.
struct Room {
    // Dropped first: the workers stop before the Store closes.
    host: Option<SessionHost>,
    store: Option<Arc<Store>>,
    dir: tempfile::TempDir,
    host_key: String,
    guest_key: String,
    guest: String,
    outsider: String,
    outsider_key: String,
    outsider_id: String,
    cid: String,
}

impl Room {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            Store::initialize(&dir.path().join("state.sqlite3"), Limits::default()).unwrap(),
        );
        let host = SessionHost::start(&store);
        let owner = store.create_identity("host").unwrap().id;
        let admin = store
            .issue(&owner, Scope::operator(), now() + 3600)
            .unwrap();
        let person = |name: &str| {
            let ProvisioningOutcome::Identity { identity_id, .. } = store
                .execute_provisioning(
                    &admin.id,
                    ProvisioningCommand::Identity {
                        operation_id: format!("identity-{name}"),
                        alias: name.into(),
                        kind: IdentityKind::Human,
                        display_name: None,
                    },
                )
                .unwrap()
            else {
                panic!("identity receipt")
            };
            identity_id
        };
        let (guest_id, outsider_id) = (person("guest"), person("outsider"));
        let key = |id: &str| {
            store
                .issue(id, Scope::collaboration(vec!["*".into()]), now() + 3600)
                .unwrap()
                .id
        };
        let host_key = key(&owner);
        let Outcome::Conversation(room) = store
            .execute(
                &host_key,
                &Operation::Create {
                    request_id: "room".into(),
                    request: CreateRequest::persistent(vec![guest_id.clone(), outsider_id.clone()]),
                },
            )
            .unwrap()
        else {
            panic!("Conversation receipt")
        };
        let members = store
            .membership_snapshot(&host_key, &room.id)
            .unwrap()
            .participants;
        let place = |id: &str| {
            let member = members.iter().find(|m| m.identity_id == id).unwrap();
            member.participant_id.clone()
        };
        Self {
            host: Some(host),
            guest_key: key(&guest_id),
            guest: place(&guest_id),
            outsider: place(&outsider_id),
            outsider_key: key(&outsider_id),
            outsider_id,
            host_key,
            cid: room.id,
            store: Some(store),
            dir,
        }
    }

    fn store(&self) -> &Store {
        self.store.as_ref().unwrap()
    }

    /// The server is lost and a new one opens the same installation.
    fn restart(&mut self) {
        self.host.take().unwrap().lose();
        drop(self.store.take());
        let path = self.dir.path().join("state.sqlite3");
        let store = Arc::new(Store::open(&path, Limits::default()).unwrap());
        self.host = Some(SessionHost::start(&store));
        self.store = Some(store);
    }

    /// The outsider with `session.manage`.
    fn manager(&self) -> String {
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("session.manage".into());
        let issued = self.store().issue(&self.outsider_id, scope, now() + 3600);
        issued.unwrap().id
    }

    fn send(&self, key: &str, id: &str, expected: Option<u64>, action: Action) -> Answer {
        let request = Request {
            operation_id: id.into(),
            conversation_id: self.cid.clone(),
            session_id: CALL.into(),
            by_participant: None,
            expected_revision: expected,
            action,
        };
        match self
            .store()
            .execute(key, &Operation::SessionControl { request })
        {
            Ok(done) => Ok(Box::new(done)),
            Err(e) => Err(e.code),
        }
    }

    /// The host calls the guest, who accepts unless the call is to be
    /// cancelled. Returns the current revision.
    fn call(&self, accepted: bool) -> u64 {
        let invite = Action::Invite {
            participants: vec![self.guest.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["opus","g.711-mu"],"video":["vp8"]}),
        };
        self.send(&self.host_key, "invite", None, invite).unwrap();
        if accepted {
            let accept = Action::Accept {
                capabilities: json!({"audio":["opus"],"video":["vp8"]}),
            };
            self.send(&self.guest_key, "accept", Some(0), accept)
                .unwrap();
        }
        accepted.into()
    }

    /// The call as the host reads it, once a change of members is published.
    fn view(&self) -> SessionView {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match self.store().session_view(&self.host_key, &self.cid, CALL) {
                Err(e) if e.code == "authority-busy" && std::time::Instant::now() < until => {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                view => return view.unwrap(),
            }
        }
    }
}

type Answer = Result<Box<Outcome>, String>;

fn action(what: &str) -> Action {
    match what {
        "cancel" => Action::Cancel {
            reason_code: 487,
            reason: "called off".into(),
        },
        "end" => Action::End {
            reason_code: 200,
            reason: "closed by a manager".into(),
        },
        "codec" => Action::Renegotiate {
            codec_preferences: vec!["opus".into()],
        },
        other => panic!("no command {other}"),
    }
}

fn refusal(answer: Answer) -> String {
    answer.map_or_else(|code| code, |_| "done".into())
}

#[test]
fn a_manager_outside_the_call_can_cancel_end_and_change_its_codecs_but_a_mere_member_cannot() {
    let mut answers = Vec::new();
    for what in ["cancel", "end", "codec"] {
        let room = Room::new();
        let revision = Some(room.call(what != "cancel"));
        // The same person without the permission, who is no part of the call.
        let member = room.send(&room.outsider_key, "member", revision, action(what));
        assert_eq!(refusal(member), "forbidden", "{what}");
        assert_eq!(Some(room.view().topology_revision), revision, "{what}");
        let manager = room.send(&room.manager(), "manager", revision, action(what));
        answers.push((what, refusal(manager)));
    }
    assert_eq!(
        answers,
        ["cancel", "end", "codec"].map(|what| (what, "done".to_owned()))
    );
}

#[test]
fn a_decision_from_outside_the_call_survives_a_lost_server_and_keeps_its_answer() {
    for (what, state) in [("cancel", "cancelled"), ("end", "ended"), ("codec", "")] {
        let mut room = Room::new();
        let revision = Some(room.call(what != "cancel"));
        let manager = room.manager();
        let first = room
            .send(&manager, "manager", revision, action(what))
            .unwrap();
        room.restart();
        let view = room.view();
        if what == "codec" {
            assert_eq!(view.codec_preferences, ["opus"]);
        } else {
            assert_eq!(view.state, state);
            assert_eq!(Some(view.topology_revision), revision.map(|r| r + 1));
        }
        // The original answers the same manager, and nobody without the right.
        let again = room.send(&manager, "manager", revision, action(what));
        assert_eq!(again.as_ref().unwrap(), &first, "{what}");
        let without = room.send(&room.outsider_key, "manager", revision, action(what));
        assert_eq!(refusal(without), "forbidden", "{what}");
    }
}

#[test]
fn an_end_from_outside_the_call_names_who_ended_it() {
    let room = Room::new();
    let revision = Some(room.call(true));
    let snapshot = room
        .store()
        .conversation_snapshot(&room.host_key, &room.cid, SnapshotQuery::default())
        .unwrap();
    room.send(&room.manager(), "manager", revision, action("end"))
        .unwrap();
    let query = EventQuery {
        after: Some(snapshot.cursor),
        ..Default::default()
    };
    let named: Vec<_> = room
        .store()
        .conversation_events(&room.host_key, &room.cid, query)
        .unwrap()
        .events
        .into_iter()
        .filter_map(|event| match event.data {
            JournalData::SessionEnded(fact) => Some(fact.by_participant),
            _ => None,
        })
        .collect();
    assert_eq!(named, [Some(room.outsider.clone())]);
}

#[test]
fn a_manager_removed_from_the_conversation_cannot_end_its_call() {
    let room = Room::new();
    let revision = Some(room.call(true));
    let manager = room.manager();
    let members = room
        .store()
        .membership_snapshot(&room.host_key, &room.cid)
        .unwrap();
    let removal = MembershipRequest {
        operation_id: "remove".into(),
        conversation_id: room.cid.clone(),
        expected_revision: members.revision,
        change: MembershipAction::Remove {
            participant_id: room.outsider.clone(),
            reason: None,
        },
    };
    room.store()
        .execute_membership(&room.host_key, removal)
        .unwrap();
    let answer = room.send(&manager, "manager", revision, action("end"));
    assert_eq!(refusal(answer), "forbidden");
    assert_eq!(Some(room.view().topology_revision), revision);
}
