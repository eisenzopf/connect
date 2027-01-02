//! Two handoffs of one call can start in the same second. The later one must
//! still decide who hears whom, whatever random record IDs they were given.
use super::*;
use crate::{
    runtime_membership::topology::attempts::occupancy::{self, Lookup},
    test_clock::Clock,
    NativeHandoffOrigin, NativeMediaOrigin,
};
use connect_protocol::transitions::{
    OperationAction, OperationRecord, OperationState, OutgoingDisposition,
};
use std::{collections::BTreeSet, sync::Arc};

mod prepared_agent;
mod private_tones;

fn get(store: &Store, key: &str, operation: &str) -> OperationRecord {
    let action = OperationAction::Get {
        operation_id: operation.into(),
    };
    store.execute_operation_action(key, action).unwrap()
}

/// Admit one handoff whose random record ID is `wanted`. A refused draw is
/// cancelled before it starts, so it never orders media.
pub(super) fn admit(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    issuer: usize,
    name: &str,
    wanted: impl Fn(&str) -> bool,
) -> NativeHandoffOrigin {
    for draw in 0..200 {
        let revision = f.runtime_session().session.topology_revision;
        let mut command =
            handoff_reads::command(f, sources, OutgoingDisposition::Observe, revision);
        command.operation_id = format!("{name}-{draw}");
        let key = &f.keys[issuer];
        f.store
            .admit_transition_command(key, command.clone())
            .unwrap();
        let origin = f.store.native_handoff_origin(key, command.clone()).unwrap();
        if wanted(origin.record_id()) {
            return origin;
        }
        let cancel = OperationAction::Cancel {
            operation_id: format!("cancel-{name}-{draw}"),
            target_operation_id: command.operation_id,
            reason: None,
        };
        f.store.execute_operation_action(key, cancel).unwrap();
    }
    panic!("no such record ID in 200 draws")
}

/// Start, observe and complete one admitted handoff. `closed` was still
/// listening from the handoff before it and may hear nobody from now on.
pub(super) fn complete(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    origin: &NativeHandoffOrigin,
    closed: Option<&NativeMediaOrigin>,
    revision: u64,
) {
    complete_with(f, sources, origin, closed, revision, &[]);
}

type Route = crate::NativeEstablishedMedia<()>;

/// The same, with the routes that the audio cut itself installs. Each names
/// who listens and to whom.
pub(super) fn complete_with(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    origin: &NativeHandoffOrigin,
    closed: Option<&NativeMediaOrigin>,
    revision: u64,
    edges: &[[&Arc<NativeMediaOrigin>; 2]],
) -> Vec<Route> {
    complete_watched(f, sources, origin, closed, revision, edges, || {})
}

/// The same, with a look at the call once the handoff was started and its
/// outcome is not recorded yet.
fn complete_watched(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    origin: &NativeHandoffOrigin,
    closed: Option<&NativeMediaOrigin>,
    revision: u64,
    edges: &[[&Arc<NativeMediaOrigin>; 2]],
    look: impl FnOnce(),
) -> Vec<Route> {
    let (receipt, routes) = switch(f, sources, origin, closed, revision, edges, look);
    f.store.complete_native_handoff(&receipt).unwrap().unwrap();
    routes
}

/// Up to the recorded switch. The handoff itself is not completed yet.
fn switch(
    f: &Fixture,
    sources: &[Arc<NativeMediaOrigin>],
    origin: &NativeHandoffOrigin,
    closed: Option<&NativeMediaOrigin>,
    revision: u64,
    edges: &[[&Arc<NativeMediaOrigin>; 2]],
    look: impl FnOnce(),
) -> (crate::NativeHandoffApplied, Vec<Route>) {
    let mut plan = handoff_custody::plan(f, sources, origin, OutgoingDisposition::Observe);
    if let Some(closed) = closed {
        plan["receivers"][closed.runtime_connection_id()] = json!([]);
    }
    // Every port in the Session took part in each handoff before this one.
    for port in sources {
        plan["expected_receiver_revisions"][port.runtime_connection_id()] = json!(revision);
    }
    let read = f.store.try_native_handoff_read(origin, sources).unwrap();
    let incoming = read.media(sources[2].connection_id(), None).unwrap();
    if incoming.target().handoff_preparation {
        plan["activate_muted"] = json!(sources[2].runtime_connection_id());
    }
    let lease = f
        .store
        .prepare_native_handoff(read, plan.clone())
        .unwrap()
        .unwrap();
    let read = f.store.native_handoff_attempt_read(&lease).unwrap();
    let (attempt, cut) = f.store.begin_native_handoff(lease, read).unwrap();
    let audio = BTreeSet::from([crate::EstablishedRtpFormat::new("audio", "opus").unwrap()]);
    let requests = edges
        .iter()
        .map(|[to, from]| crate::NativeEstablishedRouteRequest {
            target: Arc::clone(to),
            source: Some(Arc::clone(from)),
            footprint: crate::EstablishedRtpFootprint {
                target: audio.clone(),
                source: Some(audio.clone()),
            },
        })
        .collect();
    let routes = f
        .store
        .stage_native_handoff_rtp_cut(&attempt.admission(), &cut, requests)
        .unwrap()
        .into_iter()
        .map(|permit| permit.into_binding(()))
        .collect();
    drop(cut);
    let observed = handoff_custody::observation(sources, origin, &plan);
    let metadata = crate::native_stream_projection::unchanged_audience_metadata_for_test(&observed);
    let receipt = attempt.applied(observed, metadata).unwrap();
    look();
    f.store.record_native_handoff_applied(&receipt).unwrap();
    (receipt, routes)
}

pub(super) fn hears(store: &Store, target: &NativeMediaOrigin, source: &NativeMediaOrigin) -> bool {
    let audio = BTreeSet::from([crate::EstablishedRtpFormat::new("audio", "opus").unwrap()]);
    let formats = crate::EstablishedRtpFootprint {
        target: audio.clone(),
        source: Some(audio),
    };
    store
        .try_install_native_selected_rtp(target, Some(source), &formats, |facts| {
            Ok(facts.expires_at())
        })
        .is_ok_and(|route| route.admit().is_ok())
}

/// The handoff that decides this person's audio in the original process.
fn deciding(store: &Store, runtime: &str, person: &NativeMediaOrigin) -> String {
    let line = [person.connection_id().to_owned()];
    match occupancy::current(
        &store.connection().unwrap(),
        runtime,
        "session",
        &line,
        None,
    )
    .unwrap()
    {
        Lookup::Mounted(Some(cut)) => cut.record,
        _ => panic!("no handoff"),
    }
}

/// Four people in one call, each on an ordinary signed connection.
pub(super) async fn call() -> (Fixture, Vec<crate::SessionOfferLease>) {
    call_where_all_may(&[]).await
}

/// The same call, in which everybody has these permissions as well.
async fn call_where_all_may(more: &[&str]) -> (Fixture, Vec<crate::SessionOfferLease>) {
    let audio = vec!["audio".into(), "video".into()];
    let mut f = Fixture::with_identity_kinds(audio, [(); 3].map(|()| IdentityKind::Human));
    for index in 0..4 {
        handoff_preparation::grant(&mut f, index);
        let key = &f.keys[index];
        let mut operations = f.store.revalidate(key).unwrap().scope.operations;
        operations.push("operation.cancel".into());
        operations.extend(more.iter().map(|name| (*name).to_owned()));
        f.set_operations(key, &operations);
    }
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let mut offers = Vec::new();
    for index in 0..4 {
        let request = f.native_request_for(index, 600, &format!("call-{index}"));
        offers.push(f.signed_consultation_offer(index, &request).await);
    }
    (f, offers)
}

#[tokio::test]
async fn the_later_of_two_handoffs_in_one_second_decides_who_hears_whom() {
    let (f, offers) = call().await;
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    // The first agent hands the caller to the second, who hands on to a third.
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, second, third] = &people[..] else {
        unreachable!()
    };
    f.engage_session();

    let clock = Clock::at(crate::now());
    let sources = [first, caller, second, third].map(Arc::clone);
    let older = admit(&f, &sources, 0, "older", |record| record > "opr_8");
    complete(&f, &sources, &older, None, 1);
    for from in [caller, second] {
        assert!(hears(&f.store, first, from), "the first agent observes");
    }
    assert!(hears(&f.store, caller, second) && hears(&f.store, second, caller));

    let sources = [second, caller, third, first].map(Arc::clone);
    let newer = admit(&f, &sources, 2, "newer", |record| {
        record < older.record_id()
    });
    complete(&f, &sources, &newer, Some(first), 2);
    drop(clock);
    let [a, b] = [(&older, 0), (&newer, 2)]
        .map(|(origin, issuer)| get(&f.store, &f.keys[issuer], &origin.request().operation_id));
    assert_eq!(a.created_at, b.created_at);
    assert!(older.record_id() > newer.record_id());
    assert_eq!([a.state, b.state], [OperationState::Completed; 2]);

    let mut heard = Vec::new();
    for (to, target) in people.iter().enumerate() {
        for (from, source) in people.iter().enumerate() {
            if to != from && hears(&f.store, target, source) {
                heard.push((to, from));
            }
        }
    }
    // The caller and the third agent talk, the second listens to both, and
    // the first agent hears nobody.
    assert_eq!(heard, [(1, 3), (2, 1), (2, 3), (3, 1)]);

    let runtime = f.store.runtime_epoch().to_owned();
    for person in [caller, second, third] {
        assert_eq!(deciding(&f.store, &runtime, person), newer.record_id());
    }
    drop((_watch, offers));
    let next = f.restart();
    assert_ne!(next.store.runtime_epoch(), runtime);
    for person in [caller, second, third] {
        assert_eq!(deciding(&next.store, &runtime, person), newer.record_id());
    }
    assert_eq!(deciding(&next.store, &runtime, first), older.record_id());
}

/// A new private pair may take over the audience of one handoff only: the
/// newest completed one, and only for its own speaker and caller.
#[tokio::test]
async fn only_the_newest_completed_direct_handoff_is_a_consultation_predecessor() {
    let (f, mut offers) = call().await;
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, second, third] = &people[..] else {
        unreachable!()
    };
    f.engage_session();
    let named = |session: &str, primary: &NativeMediaOrigin, remote: &NativeMediaOrigin| {
        let db = f.store.connection().unwrap();
        f.store
            .consultation_predecessor(
                &db,
                session,
                Some(primary.connection_id()),
                remote.connection_id(),
            )
            .unwrap()
    };
    let sources = [first, caller, second, third].map(Arc::clone);
    let one = admit(&f, &sources, 0, "one", |_| true);
    assert!(named("session", second, caller).is_none(), "only accepted");
    complete(&f, &sources, &one, None, 1);
    let prior = named("session", second, caller).expect("a completed handoff");
    assert_eq!(prior.record, one.record_id());
    assert_eq!(prior.parent, None, "no private consultation was ended");
    assert_eq!(prior.released_holds, "[]");
    for (what, session, primary, remote) in [
        ("the observer", "session", first, caller),
        ("a bystander", "session", third, caller),
        ("the caller as speaker", "session", caller, second),
        ("another remote", "session", second, first),
        ("another Session", "elsewhere", second, caller),
    ] {
        assert!(named(session, primary, remote).is_none(), "{what}");
    }

    let sources = [second, caller, third, first].map(Arc::clone);
    let two = admit(&f, &sources, 2, "two", |_| true);
    assert_eq!(
        named("session", second, caller)
            .map(|p| p.record)
            .as_deref(),
        Some(one.record_id()),
        "an accepted handoff has not moved the call yet"
    );
    complete(&f, &sources, &two, Some(first), 2);
    assert!(named("session", second, caller).is_none(), "handed on");
    let next = named("session", third, caller).expect("the newer handoff");
    assert_eq!(next.record, two.record_id());
    offers.remove(1).retire();
    assert!(named("session", third, caller).is_none(), "the caller left");
}

/// The first handoff lets the old agent keep listening. The second one ends
/// that at once. A later private talk that returns must not bring it back,
/// and neither must a recheck or a restart.
#[tokio::test]
async fn a_later_handoff_ends_what_an_older_one_let_its_observer_hear() {
    let (f, offers) = call().await;
    let watch = f.store.start_media_authorization_watcher().unwrap();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, second, third] = &people[..] else {
        unreachable!()
    };
    f.engage_session();
    let sources = [first, caller, second, third].map(Arc::clone);
    let older = admit(&f, &sources, 0, "older", |_| true);
    let observing = [[first, caller], [first, second]];
    let heard = complete_with(&f, &sources, &older, None, 1, &observing);
    assert!(heard.iter().all(|route| route.admit().is_ok()));

    let sources = [second, caller, third, first].map(Arc::clone);
    let newer = admit(&f, &sources, 2, "newer", |_| true);
    assert!(
        heard.iter().all(|route| route.admit().is_ok()),
        "an accepted handoff has not moved the call yet"
    );
    let talking = [[caller, third], [third, caller], [second, caller]];
    let now = complete_with(&f, &sources, &newer, Some(first), 2, &talking);
    for (route, [_, from]) in heard.iter().zip(observing) {
        let from = from.connection_id();
        assert!(route.admit().is_err(), "still hears {from}");
        assert!(route.is_terminal(), "could hear {from} again");
    }
    assert!(now.iter().all(|route| route.admit().is_ok()));

    // Each port's own newest handoff decides, also in the journal's replay.
    let runtime = f.store.runtime_epoch().to_owned();
    let over = |store: &Store, port: &NativeMediaOrigin, record: &NativeHandoffOrigin| {
        let db = store.connection().unwrap();
        let port = port.runtime_connection_id();
        occupancy::superseded(&db, &runtime, "session", record.record_id(), port).unwrap()
    };
    let check = |store: &Store| {
        assert!(over(store, caller, &older) && over(store, second, &older));
        assert!(!over(store, first, &older), "nothing later seated them");
        assert!(![caller, second, third]
            .iter()
            .any(|p| over(store, p, &newer)));
    };
    check(&f.store);
    drop((watch, offers));
    let next = f.restart();
    assert_ne!(next.store.runtime_epoch(), runtime);
    check(&next.store);
    for (route, [to, from]) in heard.iter().zip(observing) {
        assert!(route.admit().is_err());
        assert!(!hears(&next.store, to, from), "the restart revived a grant");
    }
}

/// The switch is recorded, and the connections it was made with are checked
/// once more. One that ended since is still that connection, and so is one
/// whose person just lost it and that is not taken away yet. Another turn, a
/// later membership or another person on it is not.
#[tokio::test]
async fn a_connection_of_the_running_call_counts_only_as_the_switch_found_it() {
    let (f, mut offers) = call().await;
    f.engage_session();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let sources = [0, 1, 2, 3].map(|person| people[person].clone());
    let handoff = admit(&f, &sources, 0, "direct", |_| true);
    let (receipt, _) = switch(&f, &sources, &handoff, None, 1, &[], || {});
    let counts = |person: usize, change: fn(&mut serde_json::Value)| {
        let id = people[person].connection_id();
        let answer = f.store.handoff_leg_for_test(&receipt, id, change);
        answer.unwrap()
    };
    let as_found = |_: &mut serde_json::Value| {};
    let later_turn = |leg: &mut serde_json::Value| {
        leg["generation"] = json!(leg["generation"].as_u64().unwrap() + 1);
    };
    let later_member = |leg: &mut serde_json::Value| {
        leg["membership_epoch"] = json!(leg["membership_epoch"].as_u64().unwrap() + 1);
    };
    let someone_else = |leg: &mut serde_json::Value| leg["participant_id"] = json!("someone");
    for person in 0..3 {
        assert!(counts(person, as_found));
        assert!(!counts(person, later_turn));
        assert!(!counts(person, later_member));
        assert!(!counts(person, someone_else));
    }
    // The moment inside a removal: the right is gone, the connection is listed.
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    assert!(f.store.revalidate(&f.keys[2]).is_err());
    assert!(counts(2, as_found), "it is ending since the switch");
    for change in [later_turn, later_member, someone_else] {
        assert!(!counts(2, change), "ending, and not the one of the switch");
    }
    offers.remove(2).retire();
    assert!(counts(2, as_found), "it ended after the switch");
    assert!(!counts(2, later_member), "ended, and of a later membership");
    let done = f.store.complete_native_handoff(&receipt).unwrap();
    assert_eq!(done.unwrap().state, OperationState::Completed);
}

/// The same moment, and the handoff is completed in it. That records what was
/// heard and gives the person who is being removed nothing back.
#[tokio::test]
async fn a_handoff_completes_while_its_new_speaker_is_being_removed() {
    let (f, mut offers) = call().await;
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    f.engage_session();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let sources = [0, 1, 2, 3].map(|person| people[person].clone());
    let handoff = admit(&f, &sources, 0, "direct", |_| true);
    let (receipt, _) = switch(&f, &sources, &handoff, None, 1, &[], || {});
    let admin = f.store.revalidate(&f.admin).unwrap();
    f.store.revoke(&admin, &f.keys[2]).unwrap();
    let done = f.store.complete_native_handoff(&receipt).unwrap();
    assert_eq!(
        done.expect("refused while they are being removed").state,
        OperationState::Completed
    );
    for (to, from) in [(1, 2), (2, 1), (2, 0), (2, 3)] {
        assert!(!hears(&f.store, &people[to], &people[from]), "{to} {from}");
    }
    assert!(hears(&f.store, &people[0], &people[1]), "the others go on");
    let refused = f.store.revalidate(&f.keys[2]);
    assert!(refused.is_err(), "the record gives no right back");
    offers.remove(2).retire();
    assert!(!hears(&f.store, &people[1], &people[2]));
}
