//! A consultation asks for the moved phone that is to wait. The Session names
//! the live line each time; the Store keeps nothing of it.
use super::*;
use crate::{
    transitions::waiting_telephone, ConsultationOwner, ConsultationRecord, ConsultationTurn,
};
use connect_protocol::transitions::{HoldTreatment, TransitionRequest};
use std::sync::Mutex;

const MOVED: &str = "conn_moved_phone";

/// The Session's one line, if it has one now.
#[derive(Default)]
struct Session(Mutex<Option<Arc<InstalledTelephoneOrigin>>>);
impl Session {
    fn has(&self, line: Option<Arc<InstalledTelephoneOrigin>>) {
        *self.0.lock().unwrap() = line;
    }
}
impl ConsultationOwner for Session {
    fn decide(&self, _: &ConsultationTurn) -> crate::Result<()> {
        Err(Error::forbidden())
    }
    fn recorded(&self, _: &ConsultationTurn, _: ConsultationRecord) {}
    fn ended(&self, _: &ConsultationTurn, _: bool) {}
    fn invitation(&self, _: &str, _: &str, _: &str) -> Option<String> {
        None
    }
    /// It answers whatever was asked, so each check here is the Store's own.
    fn moved_telephone(
        &self,
        _: &str,
        _: &str,
    ) -> crate::Result<Option<Arc<InstalledTelephoneOrigin>>> {
        Ok(self.0.lock().unwrap().clone())
    }
    fn moved_telephones(&self, _: &str) -> crate::Result<Vec<Arc<InstalledTelephoneOrigin>>> {
        Ok(self.0.lock().unwrap().clone().into_iter().collect())
    }
}

struct Waiting {
    p: Phone,
    session: Arc<Session>,
}
impl Waiting {
    fn new() -> Self {
        let p = Phone::new();
        let session = Arc::new(Session::default());
        p.f.store
            .install_consultation_owner(session.clone())
            .unwrap();
        session.has(Some(p.install(p.facts()).unwrap()));
        Self { p, session }
    }
    fn request(&self, held: &str) -> TransitionRequest {
        TransitionCommand {
            operation_id: "consult-beside-the-phone".into(),
            conversation_id: self.p.f.cid.clone(),
            session_id: self.p.facts().session_id,
            connection_id: Some("some-device".into()),
            expected_revision: 0,
            intent: TransitionIntent::Consult {
                retained_connid: held.into(),
                private_participants: vec![self.p.f.pids[1].clone(), self.p.f.pids[2].clone()],
                hold_treatment: HoldTreatment::Silence,
            },
            payload_extensions: Default::default(),
        }
        .with_expiry(crate::now() + 60)
    }
    fn finds(&self, request: &TransitionRequest, id: &str) -> crate::Result<bool> {
        let store = &self.p.f.store;
        let actor = store.revalidate(&self.p.f.keys[1]).unwrap();
        let c = store.connection()?;
        waiting_telephone::find(&c, store, &actor, request, id).map(|found| found.is_some())
    }
}

#[test]
fn a_moved_phone_is_found_only_as_the_one_who_waits_in_its_own_call() {
    let w = Waiting::new();
    let own = w.request(MOVED);
    assert!(w.finds(&own, MOVED).unwrap());
    // As neither the connection that asks nor the one that waits.
    assert!(!w.finds(&w.request("some-device"), MOVED).unwrap());
    refused(w.finds(&own, "some-device"));
    // Under another name, in another Session and in another conversation.
    refused(w.finds(&w.request("another-line"), "another-line"));
    let mut other = w.request(MOVED);
    other.session_id = "another-session".into();
    refused(w.finds(&other, MOVED));
    let mut other = w.request(MOVED);
    other.conversation_id = "another-conversation".into();
    refused(w.finds(&other, MOVED));
    // No other command finds it.
    let mut other = w.request(MOVED);
    other.intent = TransitionIntent::ConsultReturn {
        consultation_record_id: "original".into(),
        retained_connid: MOVED.into(),
    };
    assert!(!w.finds(&other, MOVED).unwrap());
}

/// From the phone only its own person asks, and this actor is somebody else.
#[test]
fn nobody_else_asks_from_a_moved_phone() {
    let w = Waiting::new();
    let mut from = w.request("some-device");
    from.connection_id = Some(MOVED.into());
    refused(w.finds(&from, MOVED));
    let store = &w.p.f.store;
    let owner = store.revalidate(&w.p.f.keys[0]).unwrap();
    assert_eq!(owner.identity_id, w.p.facts().identity_id);
    let c = store.connection().unwrap();
    let found = waiting_telephone::find(&c, store, &owner, &from, MOVED).unwrap();
    assert!(found.is_some());
}

#[test]
fn the_store_keeps_no_line_that_the_session_has_dropped() {
    let w = Waiting::new();
    let request = w.request(MOVED);
    assert!(w.finds(&request, MOVED).unwrap());
    w.session.has(None);
    assert!(!w.finds(&request, MOVED).unwrap());
}

/// The Session still names the line. The Store refuses it on its own.
#[test]
fn a_moved_phone_that_lost_a_right_cannot_wait() {
    type Loss = fn(&Phone);
    let losses: [(&str, Loss); 3] = [
        ("route credential", |p| {
            let admin = p.f.store.revalidate(&p.f.admin).unwrap();
            p.f.store.revoke(&admin, &p.route).unwrap();
        }),
        ("telephone device", |p| {
            p.f.store
                .execute_provisioning(
                    &p.f.admin,
                    ProvisioningCommand::RevokeDevice {
                        operation_id: "revoke-waiting-phone".into(),
                        device_id: "telephone-device".into(),
                        expected_revision: 0,
                    },
                )
                .unwrap();
        }),
        ("moved member", |p| {
            leave(&p.f, 0, view(&p.f).topology_revision)
        }),
    ];
    for (name, lose) in losses {
        let w = Waiting::new();
        let request = w.request(MOVED);
        assert!(w.finds(&request, MOVED).unwrap(), "{name}");
        lose(&w.p);
        let after = w.finds(&request, MOVED);
        assert_eq!(after.err().expect(name).code, "forbidden", "{name}");
    }
}

/// The sound plan must name every line of the call. The Session says which
/// there are, and the Store refuses a line that is not of this call.
#[test]
fn every_line_of_the_call_is_on_its_roster() {
    let w = Waiting::new();
    let f = w.p.facts();
    let c = w.p.f.store.connection().unwrap();
    let roster = waiting_telephone::roster(&c, &f.conversation_id, &f.session_id).unwrap();
    assert_eq!(roster, [f.runtime_connection_id].into());
    for (conversation, session) in [
        (f.conversation_id.as_str(), "another-session"),
        ("another-conversation", f.session_id.as_str()),
    ] {
        let other = waiting_telephone::roster(&c, conversation, session);
        assert_eq!(other.unwrap_err().code, "forbidden");
    }
    w.session.has(None);
    let gone = waiting_telephone::roster(&c, &f.conversation_id, &f.session_id).unwrap();
    assert!(gone.is_empty());
}
