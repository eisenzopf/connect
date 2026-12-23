//! Who may list a consulted person before, during and after the handoff that
//! makes them public. Every leg is a signed offer and the consultation and
//! handoff use their real records. The device move is a controlled
//! observation. No media.
use super::*;
use crate::connection_control::tests::{handoff_custody, handoff_reads};
use crate::{NativeHandoffAttempt, NativeMediaOrigin};
use connect_protocol::{
    provisioning::IdentityKind,
    transitions::{OperationState, OutgoingDisposition},
};

const MOVED: &str = "new-device";

struct Scene {
    f: Fixture,
    legs: Vec<Offered>,
    record: String,
    /// Where each member's events stood before the private leg was offered.
    cursors: Vec<String>,
    /// The consulted person's connection, and whether they changed device.
    private: String,
    moved: Arc<AtomicUsize>,
    // Holds the consultation's controller authority for the whole test.
    _consultation: crate::NativeConsultationOrigin,
}

/// Member 0 consults member 2 in private while member 1, the customer, waits.
async fn consulting() -> Scene {
    let kinds = [IdentityKind::Ai, IdentityKind::Human, IdentityKind::System];
    let mut f = Fixture::with_identity_kinds(vec!["audio".into(), "video".into()], kinds);
    consultation_reads::grant_consultation_scopes(&mut f, false);
    for member in [0, 2] {
        handoff_reads::add_policy(&f, member);
    }
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let first = json!({"stream_revision":1});
    let mut legs = Vec::new();
    for member in 0..3 {
        let request = f.native_request_for(member, 600, &format!("leg-{member}"));
        let bindings = [binding("audio")];
        legs.push(offer(&f, member, &request, first.clone(), Some(&bindings)).await);
    }
    let sources = origins(&legs);
    let (command, _) = consultation_reads::admit_consultation(&f, &sources, None);
    let (consultation, _) = consultation_audiences::execution_controller(&f, command);
    let cursors = (0..3)
        .map(|member| page(&reader(&f), &f.keys[member], None, 100).cursor)
        .collect();
    let request = consultation_audiences::candidate_request(&f, &consultation, "private", 2);
    let details = json!({"stream_revision":2,"private_consultation":{
        "profile":"connect-private-audio-v1",
        "operation_record_id":consultation.record_id(),
        "prepared_muted":true
    }});
    let leg = offer(&f, 2, &request, details, Some(&[binding("audio")])).await;
    let private = leg.lease.origin().clone();
    legs.push(leg);
    let (receipt, ()) = consultation_audiences::establish(
        &f,
        &sources,
        &private,
        &consultation,
        |_, _, _, _, _| {},
    );
    f.store
        .record_native_consultation_decoded(&receipt)
        .unwrap();
    f.store
        .complete_native_consultation(&receipt)
        .unwrap()
        .unwrap();
    // The consulted person's first connection is not part of the handoff.
    legs[2].lease.retire();
    f.engage_session();
    let private = private.connection_id().to_owned();
    let moved = device_change(&f, &private);
    Scene {
        record: consultation.record_id().to_owned(),
        cursors,
        f,
        legs,
        private,
        moved,
        _consultation: consultation,
    }
}

fn origins(legs: &[Offered]) -> Vec<Arc<NativeMediaOrigin>> {
    legs.iter().map(|l| l.lease.origin().clone()).collect()
}

/// Lets a test say that the consulted person now speaks from a new device.
fn device_change(f: &Fixture, private: &str) -> Arc<AtomicUsize> {
    let source = connections(&all(&reader(f), 2))
        .into_iter()
        .find(|c| c.connection_id == private)
        .unwrap();
    let owner = f.store.revalidate(&f.keys[2]).unwrap().identity_id;
    let moved = Arc::new(AtomicUsize::new(0));
    let read = moved.clone();
    f.store
        .install_runtime_publications(
            move |_, _, _| {
                if read.load(Ordering::Acquire) == 0 {
                    return Ok(Some(vec![]));
                }
                Ok(Some(vec![crate::RuntimePublication {
                    topology_revision: 100,
                    target: ConnectionState {
                        connection_id: MOVED.into(),
                        generation: source.generation + 1,
                        revision: 2,
                        replaces: Some(source.connection_id.clone()),
                        ..source.clone()
                    },
                    current_identity: Some(owner.clone()),
                    claimed_candidate: false,
                }]))
            },
            |_, _, _| panic!("a live snapshot never reads receipts"),
        )
        .unwrap();
    moved
}

impl Scene {
    /// Whether this member lists the consulted person, before and after a
    /// device change, and with which streams.
    fn listed(&self, member: usize) -> [bool; 2] {
        [(0, self.private.as_str()), (1, MOVED)].map(|(moved, name)| {
            self.moved.store(moved, Ordering::Release);
            let items = all(&reader(&self.f), member);
            self.moved.store(0, Ordering::Release);
            let found = connections(&items)
                .into_iter()
                .find(|c| c.connection_id == name);
            let heard = streams(&items)
                .iter()
                .any(|s| s.connection_id.as_deref() == Some(name));
            // The controlled move has no physical owner, so it has no stream.
            assert_eq!(heard, found.is_some() && moved == 0, "{name}");
            let shown = found.is_some();
            assert!(found.is_none_or(|c| c.state == "ready"));
            // The later-page check has to agree with the first capture.
            let actor = self.f.store.revalidate(&self.f.keys[member]).unwrap();
            let state = ConnectionState {
                connection_id: name.into(),
                replaces: (moved == 1).then(|| self.private.clone()),
                ..connections(&all(&reader(&self.f), 2))
                    .into_iter()
                    .find(|c| c.connection_id == self.private)
                    .unwrap()
            };
            let later = self
                .f
                .store
                .snapshot_connection_visible_for_test(&actor, &self.f.cid, &state)
                .unwrap();
            assert_eq!(later, shown, "{name}: a later page disagrees");
            shown
        })
    }

    fn private(&self, when: &str) {
        assert_eq!(self.listed(0), [true; 2], "{when}: the asking member");
        assert_eq!(self.listed(1), [false; 2], "{when}: the customer");
        assert_eq!(self.listed(2), [true; 2], "{when}: the consulted person");
    }

    /// Events about the private leg that this member can read.
    fn mentions(&self, member: usize) -> usize {
        let query = EventQuery {
            after: Some(self.cursors[member].clone()),
            ..Default::default()
        };
        let page = self
            .f
            .store
            .conversation_events(&self.f.keys[member], &self.f.cid, query)
            .unwrap();
        assert!(page.snapshot.is_none() && !page.has_more);
        page.events
            .iter()
            .filter(|e| {
                serde_json::to_string(e)
                    .unwrap()
                    .contains(self.private.as_str())
            })
            .count()
    }

    /// Hand the customer over to the consulted person, up to the moment at
    /// which the switch has started and its result is still open.
    fn switching(&self) -> (NativeHandoffAttempt, serde_json::Value) {
        let (f, legs) = (&self.f, origins(&self.legs));
        let sources = [legs[0].clone(), legs[1].clone(), legs[3].clone()];
        let kept = OutgoingDisposition::Observe;
        let revision = f.runtime_session().session.topology_revision;
        let mut command = handoff_reads::command(f, &sources, kept, revision);
        command
            .payload_extensions
            .insert("consultation_record_id".into(), json!(self.record));
        f.store
            .admit_transition_command(&f.keys[0], command.clone())
            .unwrap();
        let origin = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
        self.private("accepted");
        let mut plan = handoff_custody::plan(f, &sources, &origin, kept);
        // The consultation already changed what these three could hear.
        for (leg, now) in [(0, 2), (1, 2), (3, 3)] {
            plan["expected_receiver_revisions"][legs[leg].runtime_connection_id()] = json!(now);
        }
        let read = f.store.try_native_handoff_read(&origin, &sources).unwrap();
        let lease = f
            .store
            .prepare_native_handoff(read, plan.clone())
            .unwrap()
            .unwrap();
        self.private("prepared");
        let attempt = handoff_custody::begin(f, lease);
        self.private("started");
        let observed = handoff_custody::observation(&sources, &origin, &plan);
        (attempt, observed)
    }
}

#[tokio::test]
async fn a_consulted_person_is_listed_for_the_customer_only_after_the_confirmed_handoff() {
    let scene = consulting().await;
    scene.private("consulting");
    let (attempt, observed) = scene.switching();
    let store = &scene.f.store;
    assert!(scene.mentions(0) > 0 && scene.mentions(2) > 0);
    assert_eq!(scene.mentions(1), 0);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    store.record_native_handoff_applied(&receipt).unwrap();
    let done = store.complete_native_handoff(&receipt).unwrap().unwrap();
    assert_eq!(done.state, OperationState::Completed);
    for member in 0..3 {
        assert_eq!(scene.listed(member), [true; 2], "public to member {member}");
    }
    // Being public now does not disclose what was recorded in private.
    assert_eq!(scene.mentions(1), 0);
}

#[tokio::test]
async fn an_unknown_handoff_result_keeps_the_consulted_person_private() {
    let scene = consulting().await;
    let (attempt, _) = scene.switching();
    scene
        .f
        .store
        .record_native_handoff_uncertain(&attempt)
        .unwrap();
    scene.private("unknown result");
}
