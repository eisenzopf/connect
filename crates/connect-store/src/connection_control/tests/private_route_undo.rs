//! What ends, and what leaves alone, the private audio of a pair whose route
//! is already in use. Asking the Store for a new route would answer another
//! question, so each test sends packets on the route from before the event.
use super::*;
use crate::{
    EstablishedRtpFootprint, EstablishedRtpFormat, MediaAuthorizationWatcher,
    NativeEstablishedMedia, NativeMediaOrigin, NativePrivateConsultationSeal,
};
use connect_protocol::transitions::{OperationAction, OperationState, OutgoingDisposition};
use std::{collections::BTreeSet, sync::Arc};

/// The seal of the private audio, and the Store's own route watcher.
type Live = (
    Arc<NativePrivateConsultationSeal>,
    MediaAuthorizationWatcher,
);

/// The switch is recorded. The consultation itself is still open.
fn switched() -> (consultation_audiences::EstablishedFixture, Live) {
    consultation_audiences::capture_started_fixture(
        IdentityKind::Human,
        |f, _, _, attempt, read| {
            let watcher = f.store.start_media_authorization_watcher().unwrap();
            let seal = f.store.seal_native_private_consultation(attempt, read);
            (seal.unwrap(), watcher)
        },
    )
}
fn completed() -> (consultation_audiences::EstablishedFixture, Live) {
    let (fixture, live) = switched();
    let (f, .., receipt) = &fixture;
    f.store.record_native_consultation_decoded(receipt).unwrap();
    f.store.complete_native_consultation(receipt).unwrap();
    (fixture, live)
}

/// The agent hears the consultant, and the consultant hears the agent.
struct Pair<'a> {
    f: &'a Fixture,
    ports: [&'a NativeMediaOrigin; 2],
    seal: &'a Arc<NativePrivateConsultationSeal>,
    routes: Vec<NativeEstablishedMedia<()>>,
}
impl<'a> Pair<'a> {
    fn talking(
        f: &'a Fixture,
        agent: &'a NativeMediaOrigin,
        consultant: &'a NativeMediaOrigin,
        (seal, _): &'a Live,
    ) -> Self {
        let mut pair = Self {
            f,
            ports: [agent, consultant],
            seal,
            routes: vec![],
        };
        pair.routes = pair.install().map(|route| route.unwrap()).into();
        pair.goes_on("nothing at all");
        pair
    }
    fn install(&self) -> [Result<NativeEstablishedMedia<()>>; 2] {
        let audio = || BTreeSet::from([EstablishedRtpFormat::new("audio", "opus").unwrap()]);
        let [agent, consultant] = self.ports;
        [(agent, consultant), (consultant, agent)].map(|(target, source)| {
            let footprint = EstablishedRtpFootprint {
                target: audio(),
                source: Some(audio()),
            };
            self.f.store.install_confirmed_native_private_audio(
                target,
                Some(source),
                self.seal,
                &footprint,
                |_| Ok(()),
            )
        })
    }
    fn goes_on(&self, after: &str) {
        for route in &self.routes {
            assert!(route.admit().is_ok(), "{after} stopped the pair");
        }
    }
    fn can_start_again(&self, after: &str) {
        for route in self.install() {
            assert!(route.unwrap().admit().is_ok(), "{after} keeps the pair out");
        }
    }
    fn is_over(&self, after: &str) {
        for route in &self.routes {
            assert!(route.admit().is_err(), "a packet passes after {after}");
        }
        for route in self.install() {
            assert!(route.is_err(), "{after} lets the pair start again");
        }
    }
}

#[test]
fn a_failure_that_ends_the_talk_stops_packets_and_a_missing_sound_does_not() {
    for (reason, ends) in [
        ("timeout", false),
        ("cancelled", false),
        ("remote-ended", false),
        ("primary-ended", true),
        ("consultant-ended", true),
        ("already-restored", true),
        ("native-confirmation-lost", true),
    ] {
        let (fixture, live) = switched();
        let (f, sources, candidate, _, _, receipt) = &fixture;
        let pair = Pair::talking(f, &sources[0], candidate, &live);
        f.store
            .record_native_consultation_interrupted(receipt, reason)
            .unwrap();
        if ends {
            pair.is_over(reason);
        } else {
            pair.goes_on(reason);
            pair.can_start_again(reason);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Undo {
    /// Core reported that the caller is back.
    Applied,
    /// The server says that nobody can tell what Core did.
    Uncertain,
    /// Nobody said anything until the deadline of the request.
    Expired,
}

#[test]
fn a_return_stops_packets_once_it_happened_or_may_have_happened() {
    for undo in [Undo::Applied, Undo::Uncertain, Undo::Expired] {
        let (fixture, live) = completed();
        let (f, command, key, _, sources) = consultation_returns::returning(fixture, 4);
        // The request repeated below keeps this deadline.
        let soon = command.clone().with_expiry(crate::now() + 25);
        f.store.admit_transition(&key, soon).unwrap();
        let pair = Pair::talking(&f, &sources[0], &sources[3], &live);
        let (lease, origin) = consultation_returns::prepared(&f, command, &key, &sources);
        let plan = lease.plan().unwrap();
        let read = f.store.native_consultation_return_attempt_read(&lease);
        let begun = f
            .store
            .begin_native_consultation_return(lease, read.unwrap());
        let (attempt, read) = begun.unwrap();
        drop(read);
        pair.goes_on("a return that only began");
        let mut _clock = None;
        match undo {
            Undo::Applied => {
                let seen = consultation_returns::observation(&plan);
                let metadata =
                    crate::native_stream_projection::unchanged_audience_metadata_for_test(&seen);
                let receipt = attempt.applied(seen, metadata).unwrap();
                f.store
                    .record_native_consultation_return_applied(&receipt)
                    .unwrap();
            }
            Undo::Uncertain => f
                .store
                .native_consultation_return_uncertain(&attempt)
                .unwrap(),
            Undo::Expired => {
                drop(attempt);
                let late = origin.request().expires_at + 1;
                _clock = Some(crate::test_clock::Clock::at(late));
                pair.goes_on("the deadline alone");
                let asked = OperationAction::Get {
                    operation_id: origin.request().operation_id.clone(),
                };
                let status = f.store.execute_operation_action(&f.admin, asked).unwrap();
                assert_eq!(status.state, OperationState::Unknown);
            }
        }
        pair.is_over(&format!("a return that ended {undo:?}"));
    }
}

#[test]
fn a_handoff_that_may_have_happened_stops_the_packets_of_the_talk_it_came_from() {
    let (fixture, live) = completed();
    let (f, public, candidate, private, ..) = &fixture;
    for index in [0, 2] {
        handoff_reads::add_policy(f, index);
    }
    f.engage_session();
    let sources = [&public[0], &public[1], candidate, &public[2]].map(Arc::clone);
    let revision = f.runtime_session().session.topology_revision;
    let mut command = handoff_reads::command(f, &sources, OutgoingDisposition::Observe, revision);
    command
        .payload_extensions
        .insert("consultation_record_id".into(), json!(private.record_id()));
    f.store
        .admit_transition_command(&f.keys[0], command.clone())
        .unwrap();
    let origin = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
    let pair = Pair::talking(f, &public[0], candidate, &live);
    let lease = handoff_custody::prepare(f, &sources, &origin, OutgoingDisposition::Observe);
    pair.goes_on("a handoff that did not begin");
    let attempt = handoff_custody::begin(f, lease);
    f.store.native_handoff_uncertain(attempt).unwrap();
    pair.is_over("a handoff that ended unknown");
}

/// The caller on hold is not part of the talk. Whatever becomes of them, the
/// two go on, and a route that is renewed for them later works as well.
#[test]
fn the_pair_talks_on_after_the_caller_on_hold_is_gone() {
    for gone in ["a revoked caller", "a caller who hung up"] {
        let (fixture, live) = completed();
        let (f, sources, candidate, ..) = &fixture;
        let pair = Pair::talking(f, &sources[0], candidate, &live);
        if gone == "a revoked caller" {
            f.revoke_key(&f.keys[1]);
        } else {
            f.retire_offer(&sources[1]);
        }
        pair.goes_on(gone);
        pair.can_start_again(gone);
        f.revoke_key(&f.keys[2]);
        pair.is_over("the consultant's own revocation");
    }
}
