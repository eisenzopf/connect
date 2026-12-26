//! Who may list a consulted person before, during and after the handoff that
//! makes them public. Every leg is a signed offer and the consultation and
//! handoff use their real records. The device move is a controlled
//! observation. No media.
use super::*;
use crate::connection_control::tests::{handoff_custody, handoff_reads};
use crate::{NativeHandoffAttempt, NativeMediaOrigin};
use connect_protocol::{
    events::{
        JournalData, SessionActiveConnection, SessionJoinedParticipant, SessionParticipantJoined,
        SessionStarted,
    },
    provisioning::IdentityKind,
    transitions::{OperationState, OutgoingDisposition, TransitionCommand, TransitionIntent},
};

const MOVED: &str = "new-device";
const AGAIN: &str = "third-device";
/// What the controlled owner says about the consulted person's devices.
const STAYED: usize = 0;
const ONE_MOVE: usize = 1;
const ONE_MOVE_ENDED: usize = 2;
const TWO_MOVES: usize = 3;
const TWO_MOVES_ENDED: usize = 4;

struct Scene {
    f: Fixture,
    legs: Vec<Offered>,
    asked: TransitionCommand,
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
    let (consultation, _) = consultation_audiences::execution_controller(&f, command.clone());
    let cursors = (0..3)
        .map(|member| page(&reader(&f), &f.keys[member], None, 100).cursor)
        .collect();
    let request = consultation_audiences::candidate_request(&f, &consultation, "private", 2);
    let leg = private_offer(&f, &consultation, &request).await;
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
        asked: command,
        record: consultation.record_id().to_owned(),
        cursors,
        f,
        legs,
        private,
        moved,
        _consultation: consultation,
    }
}

async fn private_offer(
    f: &Fixture,
    consultation: &crate::NativeConsultationOrigin,
    request: &PeerAuthorityRequest,
) -> Offered {
    let details = json!({"stream_revision":2,"private_consultation":{
        "profile":"connect-private-audio-v1",
        "operation_record_id":consultation.record_id(),
        "prepared_muted":true
    }});
    offer(f, 2, request, details, Some(&[binding("audio")])).await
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
                let state = read.load(Ordering::Acquire);
                if state == STAYED {
                    return Ok(Some(vec![]));
                }
                let twice = matches!(state, TWO_MOVES | TWO_MOVES_ENDED);
                let live = matches!(state, ONE_MOVE | TWO_MOVES);
                let step = |n: u64, id: &str, old: &str| crate::RuntimePublication {
                    topology_revision: 99 + n,
                    target: ConnectionState {
                        connection_id: id.into(),
                        generation: source.generation + n,
                        revision: 2,
                        replaces: Some(old.into()),
                        ..source.clone()
                    },
                    // Only the last device of the line can still be there.
                    current_identity: (live && twice == (n == 2)).then(|| owner.clone()),
                    claimed_candidate: false,
                };
                let mut line = vec![step(1, MOVED, &source.connection_id)];
                if twice {
                    line.push(step(2, AGAIN, MOVED));
                }
                Ok(Some(line))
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
        [(STAYED, self.private.as_str()), (ONE_MOVE, MOVED)].map(|(moved, name)| {
            self.moved.store(moved, Ordering::Release);
            let items = all(&reader(&self.f), member);
            self.moved.store(STAYED, Ordering::Release);
            let found = connections(&items)
                .into_iter()
                .find(|c| c.connection_id == name);
            let heard = streams(&items)
                .iter()
                .any(|s| s.connection_id.as_deref() == Some(name));
            // The controlled move has no physical owner, so it has no stream.
            assert_eq!(heard, found.is_some() && moved == STAYED, "{name}");
            let shown = found.is_some();
            assert!(found.is_none_or(|c| c.state == "ready"));
            // The later-page check has to agree with the first capture.
            let actor = self.f.store.revalidate(&self.f.keys[member]).unwrap();
            let state = ConnectionState {
                connection_id: name.into(),
                replaces: (moved == ONE_MOVE).then(|| self.private.clone()),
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

    /// Whether this member sees that the private leg and its new device ended,
    /// on the first page and on a later one.
    fn sees_the_end(&self, member: usize) -> bool {
        self.moved.store(ONE_MOVE_ENDED, Ordering::Release);
        let items = all(&reader(&self.f), member);
        self.moved.store(STAYED, Ordering::Release);
        let first = connections(&items)
            .into_iter()
            .filter(|c| [self.private.as_str(), MOVED].contains(&c.connection_id.as_str()))
            .inspect(|c| assert_eq!(c.state, "retired"))
            .count();
        let actor = self.f.store.revalidate(&self.f.keys[member]).unwrap();
        let source = connections(&all(&reader(&self.f), 2))
            .into_iter()
            .find(|c| c.connection_id == self.private)
            .unwrap();
        let ended = [(&*self.private, None), (MOVED, Some(self.private.clone()))];
        let later = ended.map(|(name, replaces)| {
            let state = ConnectionState {
                connection_id: name.into(),
                state: "retired".into(),
                replaces,
                ..source.clone()
            };
            let store = &self.f.store;
            store
                .snapshot_connection_visible_for_test(&actor, &self.f.cid, &state)
                .unwrap()
        });
        assert_eq!(later, [first == 2; 2], "a later page disagrees");
        assert!(first == 0 || first == 2, "{first}");
        first == 2
    }

    /// The consulted person's devices after two moves, as this member reads
    /// them in one snapshot, and whether each is still there.
    fn line(&self, member: usize, devices: usize) -> Vec<(String, String)> {
        self.moved.store(devices, Ordering::Release);
        let items = all(&reader(&self.f), member);
        self.moved.store(STAYED, Ordering::Release);
        connections(&items)
            .into_iter()
            .filter(|c| [self.private.as_str(), MOVED, AGAIN].contains(&c.connection_id.as_str()))
            .map(|c| (c.connection_id, c.state))
            .collect()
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

    /// Which connection first carried this member's media, as the Session owner
    /// tells everybody in it.
    async fn first_flow(&self, member: usize, leg: usize) {
        let f = &self.f;
        let connection = self.legs[leg].lease.origin().connection_id().to_owned();
        let session = f.runtime_session().session.clone();
        let identity = f.store.revalidate(&f.keys[member]).unwrap().identity_id;
        let started = JournalData::SessionStarted(SessionStarted {
            session: session.clone(),
            started_at: crate::now(),
            participants_present: vec![f.pids[member].clone()],
            active_connections: vec![SessionActiveConnection {
                connid: connection.clone(),
                participant_id: f.pids[member].clone(),
                transport: "webrtc".into(),
            }],
            negotiated_capabilities: json!({}),
        });
        let joined = JournalData::SessionParticipantJoined(SessionParticipantJoined {
            fact_id: format!("spf_{connection}"),
            session,
            membership_epoch: 1,
            participant: SessionJoinedParticipant {
                participant_id: f.pids[member].clone(),
                identity_id: identity,
                kind: IdentityKind::System,
                role: "member".into(),
                display_name: "Consulted".into(),
                joined_at: crate::now(),
            },
            via_connection: connection,
        });
        let host = f._session_host.as_ref().unwrap();
        for data in [joined, started] {
            host.publish_lifecycle_for_test(&f.store, "session", data)
                .await;
        }
    }

    /// The connections that this member learns from the lifecycle facts, by
    /// catching up on events and by reading the history for a context.
    fn told(&self, member: usize) -> [Vec<String>; 2] {
        let f = &self.f;
        let told = |events: Vec<connect_protocol::events::JournalEvent>| {
            let mut found: Vec<_> = events
                .into_iter()
                .filter_map(|event| match event.data {
                    JournalData::SessionParticipantJoined(v) => Some(v.via_connection),
                    JournalData::SessionStarted(v) => Some(v.active_connections[0].connid.clone()),
                    _ => None,
                })
                .collect();
            found.sort_unstable();
            found
        };
        let query = EventQuery {
            after: Some(self.cursors[member].clone()),
            limit: Some(100),
            ..Default::default()
        };
        let caught_up = f
            .store
            .conversation_events(&f.keys[member], &f.cid, query)
            .unwrap();
        assert!(caught_up.snapshot.is_none() && !caught_up.has_more);
        let actor = f.store.revalidate(&f.keys[member]).unwrap();
        let c = f.store.connection().unwrap();
        let history = crate::events::history_for_test(&c, &actor, &f.cid).unwrap();
        [told(caught_up.events), told(history)]
    }

    /// Who would list a member's connection if they joined only now, and who
    /// lists it because they were there when it was offered.
    fn listed_by_epoch(&self, leg: usize, member: usize) -> [bool; 2] {
        let f = &self.f;
        let actor = f.store.revalidate(&f.keys[member]).unwrap();
        let c = f.store.connection().unwrap();
        let mut reader = crate::audience::member(&c, &actor.identity_id, &f.cid, true).unwrap();
        let origin = self.legs[leg].lease.origin();
        let public = origin.left_private_consultation(&c).unwrap();
        let mut listed = || {
            let shown = origin.session_publication(&actor, &reader, public).unwrap();
            reader.membership_epoch += 1;
            shown.is_some()
        };
        let (present, later) = (listed(), listed());
        [present, later]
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

    fn confirm(&self, attempt: NativeHandoffAttempt, observed: serde_json::Value) {
        let store = &self.f.store;
        let metadata =
            crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
        let receipt = attempt.applied(observed, metadata).unwrap();
        store.record_native_handoff_applied(&receipt).unwrap();
        let done = store.complete_native_handoff(&receipt).unwrap().unwrap();
        assert_eq!(done.state, OperationState::Completed);
    }

    /// Consult the same person once more, on a new private leg. The customer
    /// and the asking member have called back, because their former
    /// connections still belong to the first consultation.
    async fn consult_again(&self) -> (crate::NativeConsultationOrigin, Vec<Offered>) {
        let f = &self.f;
        let mut legs = Vec::new();
        for member in [0, 1] {
            let request = f.enrolled_request(member, &format!("back-{member}"));
            let details = json!({"stream_revision":1});
            legs.push(offer(f, member, &request, details, Some(&[binding("audio")])).await);
        }
        let mut command = self.asked.clone();
        command.operation_id = "consult-again".into();
        command.connection_id = Some(legs[0].lease.origin().connection_id().into());
        let TransitionIntent::Consult {
            retained_connid, ..
        } = &mut command.intent
        else {
            panic!()
        };
        *retained_connid = legs[1].lease.origin().connection_id().into();
        command.expected_revision = f.runtime_session().session.topology_revision;
        f.store
            .admit_transition_command(&f.keys[0], command.clone())
            .unwrap();
        let (again, _) = consultation_audiences::execution_controller(f, command);
        let request = consultation_audiences::candidate_request(f, &again, "again", 2);
        legs.push(private_offer(f, &again, &request).await);
        (again, legs)
    }

    fn hand_over(&self) {
        let (attempt, observed) = self.switching();
        self.confirm(attempt, observed);
    }
}

#[tokio::test]
async fn a_consulted_person_is_listed_for_the_customer_only_after_the_confirmed_handoff() {
    let scene = consulting().await;
    scene.private("consulting");
    let (attempt, observed) = scene.switching();
    assert!(scene.mentions(0) > 0 && scene.mentions(2) > 0);
    assert_eq!(scene.mentions(1), 0);
    scene.confirm(attempt, observed);
    for member in 0..3 {
        assert_eq!(scene.listed(member), [true; 2], "public to member {member}");
    }
    // Being public now does not disclose that the private connection ended.
    assert_eq!(
        [0, 1, 2].map(|m| scene.sees_the_end(m)),
        [true, false, true]
    );
    // Being public now does not disclose what was recorded in private.
    assert_eq!(scene.mentions(1), 0);
}

/// A person can change device more than once while they talk in private. The
/// customer then learns the one device that is live after the handoff, and
/// neither the two before it nor that any of them ended.
#[tokio::test]
async fn two_private_moves_stay_unknown_to_the_customer_after_the_handoff_and_the_end() {
    let scene = consulting().await;
    let state = |id: &str, state: &str| (id.to_owned(), state.to_owned());
    let line = |last: &str| {
        vec![
            state(&scene.private, "retired"),
            state(MOVED, "retired"),
            state(AGAIN, last),
        ]
    };
    let pair = |when: &str| {
        for member in [0, 2] {
            assert_eq!(scene.line(member, TWO_MOVES), line("ready"), "{when}");
            let ended = scene.line(member, TWO_MOVES_ENDED);
            assert_eq!(ended, line("retired"), "{when}: ended");
        }
    };
    pair("consulting");
    for devices in [TWO_MOVES, TWO_MOVES_ENDED] {
        assert!(scene.line(1, devices).is_empty(), "consulting");
    }
    scene.hand_over();
    pair("handed over");
    assert_eq!(scene.line(1, TWO_MOVES), [state(AGAIN, "ready")]);
    assert!(scene.line(1, TWO_MOVES_ENDED).is_empty(), "the end");
    assert_eq!(scene.mentions(1), 0);
}

/// The consulted person may have sent their first media on the private leg.
/// When and how they joined stays between the two after the handoff too.
#[tokio::test]
async fn a_first_flow_on_the_private_leg_stays_private_in_events_and_history() {
    let scene = consulting().await;
    let public = scene.legs[0].lease.origin().connection_id().to_owned();
    scene.first_flow(0, 0).await;
    scene.first_flow(2, 3).await;
    let everyone = vec![public.clone(); 2];
    let mut pair = [
        public.clone(),
        public,
        scene.private.clone(),
        scene.private.clone(),
    ];
    pair.sort_unstable();
    let check = |when: &str| {
        for told in scene.told(1) {
            assert_eq!(told, everyone, "{when}: the customer");
        }
        for member in [0, 2] {
            for told in scene.told(member) {
                assert_eq!(told, pair, "{when}: member {member}");
            }
        }
    };
    check("consulting");
    scene.hand_over();
    assert_eq!(scene.listed(1), [true; 2], "the live connection");
    check("handed over");
}

/// Each consultation is private on its own. An earlier one that a handoff
/// finished says nothing about a later one with the same person.
#[tokio::test]
async fn a_later_consultation_is_private_although_an_earlier_one_was_handed_over() {
    let scene = consulting().await;
    scene.hand_over();
    let (_consultation, legs) = scene.consult_again().await;
    let again = legs[2].lease.origin().connection_id();
    for (member, both) in [(0, true), (1, false), (2, true)] {
        let listed: Vec<_> = connections(&all(&reader(&scene.f), member))
            .into_iter()
            .map(|c| c.connection_id)
            .collect();
        assert!(
            listed.contains(&scene.private),
            "the first, member {member}"
        );
        assert_eq!(listed.iter().any(|id| id == again), both, "member {member}");
    }
    let c = scene.f.store.connection().unwrap();
    let left = |leg: &Offered| leg.lease.origin().left_private_consultation(&c).unwrap();
    assert!(left(&scene.legs[3]) && !left(&legs[2]));
}

/// Handing a leg over makes it an ordinary connection, which only those who
/// were in the Session when it was offered can list.
#[tokio::test]
async fn whoever_joined_later_lists_a_handed_over_leg_no_more_than_an_ordinary_one() {
    let scene = consulting().await;
    assert_eq!(
        scene.listed_by_epoch(0, 1),
        [true, false],
        "an ordinary leg"
    );
    assert_eq!(scene.listed_by_epoch(3, 1), [false; 2], "still private");
    scene.hand_over();
    for member in 0..3 {
        for leg in [0, 3] {
            let listed = scene.listed_by_epoch(leg, member);
            assert_eq!(listed, [true, false], "leg {leg}, member {member}");
        }
    }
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
