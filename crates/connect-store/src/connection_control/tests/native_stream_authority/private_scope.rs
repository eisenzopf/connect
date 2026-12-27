//! Ordinary public connections belong to the Session owner and have no rows.
//! A private consultation must still end and refuse every media pair between
//! its caller and anyone but the person consulted.
use super::*;
use crate::transitions::private_execution::fixture::Consulted;
use crate::{EstablishedRtpFootprint, NativeEstablishedMedia, NativeMediaOrigin};
use std::sync::Arc;

const AGENT: usize = 0;
const CALLER: usize = 1;
const THIRD: usize = 2;

struct Call {
    f: Arc<Fixture>,
    leases: [crate::SessionOfferLease; 3],
}
impl Call {
    fn new() -> Self {
        let (f, leases) = signal_fixture::commanded_trio();
        Self { f, leases }
    }
    fn origin(&self, of: usize) -> &Arc<NativeMediaOrigin> {
        self.leases[of].origin()
    }
    fn read(&self, to: usize, from: usize) -> crate::Result<crate::NativeMediaRead> {
        self.f
            .store
            .try_native_media_read(self.origin(to), Some(self.origin(from)))
    }
    fn install(&self, to: usize, from: usize) -> crate::Result<NativeEstablishedMedia<()>> {
        let audio = || [crate::EstablishedRtpFormat::new("audio", "opus").unwrap()].into();
        let footprint = EstablishedRtpFootprint {
            target: audio(),
            source: Some(audio()),
        };
        self.f.store.try_install_native_selected_rtp(
            self.origin(to),
            Some(self.origin(from)),
            &footprint,
            |_| Ok(()),
        )
    }
    fn signal(&self, to: usize, from: usize) -> crate::Result<()> {
        let mut wake = crate::NativeRecoveryWait::default();
        self.f
            .store
            .try_native_signal_read(self.origin(to), self.origin(from), &mut wake)
            .map(|_| ())
    }
    fn ask(
        &self,
        operation: &str,
        primary: usize,
        retained: &str,
    ) -> crate::Result<connect_protocol::transitions::OperationRecord> {
        use connect_protocol::transitions::{HoldTreatment, TransitionCommand, TransitionIntent};
        let revision = runtime_session_on(&self.f.store.connection().unwrap(), "session")
            .session
            .topology_revision;
        self.f.store.admit_transition_command(
            &self.f.keys[AGENT],
            TransitionCommand {
                operation_id: operation.into(),
                conversation_id: self.f.cid.clone(),
                session_id: "session".into(),
                connection_id: Some(self.origin(primary).connection_id().into()),
                expected_revision: revision,
                intent: TransitionIntent::Consult {
                    retained_connid: retained.into(),
                    private_participants: [AGENT, THIRD]
                        .map(|of| self.origin(of).participant_id().to_owned())
                        .into(),
                    hold_treatment: HoldTreatment::Silence,
                },
                payload_extensions: Default::default(),
            },
        )
    }
    fn consulted<'a>(&'a self, candidate: &'a str) -> Consulted<'a> {
        let member = |of: usize| {
            let origin = self.origin(of);
            let identity = self
                .f
                .store
                .revalidate(&self.f.keys[of])
                .unwrap()
                .identity_id;
            (
                origin.participant_id().to_owned(),
                identity,
                origin.membership_epoch(),
            )
        };
        Consulted {
            store: &self.f.store,
            key: &self.f.keys[AGENT],
            conversation: &self.f.cid,
            session: "session",
            private: [member(AGENT), member(THIRD)],
            primary: self.origin(AGENT).connection_id(),
            retained: self.origin(CALLER).connection_id(),
            candidate,
        }
    }
}
fn refused<T>(result: crate::Result<T>) -> bool {
    result.is_err_and(|error| error.code == "forbidden")
}

#[test]
fn an_open_private_consultation_ends_and_refuses_the_callers_public_media_pairs() {
    let call = Call::new();
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    // The agent in either direction with the caller, and with a third person.
    let private = [
        (CALLER, AGENT),
        (AGENT, CALLER),
        (THIRD, AGENT),
        (AGENT, THIRD),
    ];
    let public = [(CALLER, THIRD), (THIRD, CALLER)];
    let running = private.map(|(to, from)| call.install(to, from).unwrap());
    let queued = running.each_ref().map(|route| route.packet_epoch());
    let outside = public.map(|(to, from)| call.install(to, from).unwrap());
    let heard = outside.each_ref().map(|route| route.packet_epoch());
    let speaking = call
        .f
        .store
        .try_install_native_selected_rtp(
            call.origin(AGENT),
            None,
            &EstablishedRtpFootprint {
                target: [crate::EstablishedRtpFormat::new("audio", "opus").unwrap()].into(),
                source: None,
            },
            |_| Ok(()),
        )
        .unwrap();

    let consulted = call.consulted("connection-consulted");
    let record = consulted.reserve("consult");
    for (to, from) in private.into_iter().chain(public) {
        assert!(
            call.read(to, from).is_ok(),
            "a reservation changed {to}<-{from}"
        );
    }
    call.signal(CALLER, AGENT).unwrap();

    // A refused opening leaves every running route as it was.
    let held = call.f.controlled_conversation_writer(AGENT);
    assert!(refused(
        consulted.open(&record, &held, || Err(Error::forbidden()))
    ));
    drop(held);
    assert!(queued.iter().all(|epoch| epoch.current()));
    assert!(running.iter().all(|route| route.admit().is_ok()));

    let held = call.f.controlled_conversation_writer(AGENT);
    consulted
        .open(&record, &held, || {
            assert!(heard.iter().all(|epoch| epoch.current()));
            Ok(())
        })
        .unwrap();
    // The caller and the third person never stop hearing each other: their
    // original packets stay admitted through the commit itself.
    assert!(heard.iter().all(|epoch| epoch.current()));
    // The writer still holds the room: nothing has had a chance to refresh.
    for (epoch, pair) in queued.iter().zip(private) {
        assert!(!epoch.current(), "{pair:?} outlived the opening commit");
    }
    assert!(running.iter().all(|route| route.admit().is_err()));
    drop(held);

    for (to, from) in private {
        assert!(refused(call.read(to, from)), "read {to}<-{from}");
        assert!(refused(call.install(to, from)), "route {to}<-{from}");
    }
    assert!(refused(call.signal(CALLER, AGENT)));
    for ((to, from), route) in public.into_iter().zip(&outside) {
        assert!(call.read(to, from).is_ok(), "read {to}<-{from}");
        assert!(route.admit().is_ok(), "route {to}<-{from}");
    }
    assert!(
        speaking.admit().is_ok(),
        "the agent must still speak in private"
    );

    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.abandon(&record, &held);
    drop(held);
    for (to, from) in private {
        assert!(
            call.read(to, from).is_ok(),
            "read {to}<-{from} after the end"
        );
        assert!(call.install(to, from).unwrap().admit().is_ok());
    }
    call.signal(CALLER, AGENT).unwrap();
    assert!(
        queued.iter().all(|epoch| !epoch.current()),
        "the end of a consultation revived queued media"
    );
}

/// Everybody in the call is on a signed device. The call then stays as it is
/// while the consultation is prepared, begun and waiting: the media engine
/// has changed nothing. The step before the engine is given the switch closes
/// it to everybody but the consulted person, and only the engine's own word
/// that it published nothing opens it again. The record of the result ends
/// every route of the caller with anyone else, also one installed meanwhile.
#[test]
fn the_call_goes_on_until_the_engine_is_given_the_switch() {
    let call = Call::new();
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    let private = [
        (CALLER, AGENT),
        (AGENT, CALLER),
        (THIRD, AGENT),
        (AGENT, THIRD),
    ];
    let public = [(CALLER, THIRD), (THIRD, CALLER)];
    let running = private.map(|(to, from)| call.install(to, from).unwrap());
    let outside = public.map(|(to, from)| call.install(to, from).unwrap());
    let open = |when: &str| {
        for (to, from) in private.into_iter().chain(public) {
            assert!(call.read(to, from).is_ok(), "read {to}<-{from} {when}");
        }
        assert!(
            running.iter().chain(&outside).all(|r| r.admit().is_ok()),
            "{when}"
        );
        call.signal(CALLER, AGENT).unwrap();
    };
    let closed = |when: &str| {
        for (to, from) in private {
            assert!(refused(call.read(to, from)), "read {to}<-{from} {when}");
            assert!(refused(call.install(to, from)), "route {to}<-{from} {when}");
        }
        for ((to, from), route) in public.into_iter().zip(&outside) {
            assert!(call.read(to, from).is_ok(), "read {to}<-{from} {when}");
            assert!(route.admit().is_ok(), "route {to}<-{from} {when}");
        }
    };
    let consulted = call.consulted("connection-consulted");
    let record = consulted.reserve("consult");
    let third = call.origin(THIRD).connection_id().to_owned();
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.open_among(&record, &held, &[&third]).unwrap();
    // The opening commit ended nothing.
    assert!(running.iter().all(|route| route.admit().is_ok()));
    drop(held);
    open("when prepared");
    // The three people are claimed from the prepare on, as before.
    let caller = call.origin(CALLER).connection_id().to_owned();
    assert!(call.ask("second", AGENT, &caller).is_err());

    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.begin(&record, &held);
    drop(held);
    open("when begun");
    // A route that is installed while the consultation waits.
    let meanwhile = call.install(CALLER, AGENT).unwrap();
    assert!(meanwhile.admit().is_ok());

    // The engine was given the switch and published nothing.
    consulted.engine_closes(&record, false);
    open("after an engine that published nothing");

    consulted.engine_closes(&record, true);
    closed("once the engine has the switch");

    // Nobody can say how the switch ended.
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.doubt(&record, &held);
    for route in running.iter().chain([&meanwhile]) {
        assert!(route.admit().is_err(), "a route outlived the record");
    }
    drop(held);
    closed("after a doubted switch");
    assert!(meanwhile.admit().is_err());
}

/// A caller beside somebody whom this Session does not own as a signed
/// device keeps the old order: the opening commit closes the call.
#[test]
fn a_selection_that_names_an_unknown_device_closes_the_call_when_prepared() {
    let call = Call::new();
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    let route = call.install(CALLER, AGENT).unwrap();
    let consulted = call.consulted("connection-consulted");
    let record = consulted.reserve("consult");
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted
        .open_among(&record, &held, &["connection-of-nobody"])
        .unwrap();
    assert!(route.admit().is_err());
    drop(held);
    assert!(refused(call.read(CALLER, AGENT)));
}

/// An ordinary reader is published from a refresh, not from a sealed route.
#[test]
fn a_published_media_snapshot_ends_at_the_commit_that_opens_a_consultation() {
    let call = Arc::new(Call::new());
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    let weak = Arc::downgrade(&call);
    let snapshot = call
        .f
        .store
        .register_native_media_snapshot_for(
            call.origin(CALLER),
            Some(call.origin(AGENT)),
            move || {
                weak.upgrade()
                    .ok_or_else(Error::forbidden)?
                    .read(CALLER, AGENT)
            },
        )
        .unwrap();
    call.f
        .store
        .try_prepare_native_media_snapshot(&snapshot)
        .unwrap();
    let queued = snapshot.admit().unwrap().packet_epoch().unwrap();
    assert!(queued.current());
    let consulted = call.consulted("connection-consulted");
    let record = consulted.reserve("consult");
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.open(&record, &held, || Ok(())).unwrap();
    assert!(!queued.current());
    assert!(snapshot.admit().is_err());
    drop(held);
    assert!(call
        .f
        .store
        .try_prepare_native_media_snapshot(&snapshot)
        .is_err());
    assert!(snapshot.admit().is_err());
}

/// The consulted person is on a connection of their own: only the two private
/// ends hear each other, and an uncertain start stays private.
#[test]
fn only_the_consulted_connection_hears_the_agent_until_the_end_is_certain() {
    let call = Call::new();
    let _watcher = call.f.store.start_media_authorization_watcher().unwrap();
    let candidate = call.origin(THIRD).connection_id().to_owned();
    let consulted = call.consulted(&candidate);
    let record = consulted.reserve("consult");
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.open(&record, &held, || Ok(())).unwrap();
    drop(held);
    let private = || {
        for (to, from) in [(AGENT, THIRD), (THIRD, AGENT)] {
            assert!(call.read(to, from).is_ok(), "read {to}<-{from}");
            assert!(call.install(to, from).unwrap().admit().is_ok());
        }
        for (to, from) in [
            (CALLER, AGENT),
            (AGENT, CALLER),
            (CALLER, THIRD),
            (THIRD, CALLER),
        ] {
            assert!(refused(call.read(to, from)), "read {to}<-{from}");
            assert!(refused(call.install(to, from)), "route {to}<-{from}");
        }
    };
    private();
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.begin(&record, &held);
    drop(held);
    private();
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.abandon(&record, &held);
    drop(held);
    private();
}

/// The public command selects its two callers from the Session owner. They have
/// no row that it could read instead.
#[test]
fn a_consultation_is_admitted_for_connections_only_the_session_owner_holds() {
    use connect_protocol::transitions::OperationState;
    let call = Call::new();
    let caller = call.origin(CALLER).connection_id().to_owned();
    assert_eq!(call.f.count("connections"), 0, "the owner keeps no row");
    assert!(refused(call.ask("unknown", AGENT, "connection-unknown")));
    let record = call.ask("consult", AGENT, &caller).unwrap();
    assert_eq!(record.state, OperationState::Accepted);

    // A caller whose connection ended cannot be held by a new consultation.
    call.leases[CALLER].retire();
    assert!(refused(call.ask("ended", AGENT, &caller)));
}

/// Until its owner's cleanup runs, an ended connection is still listed.
#[test]
fn a_consultation_cannot_hold_a_caller_whose_credential_was_withdrawn() {
    let call = Call::new();
    let caller = call.origin(CALLER).connection_id().to_owned();
    let admin = call.f.store.revalidate(&call.f.admin).unwrap();
    call.f.store.revoke(&admin, &call.f.keys[CALLER]).unwrap();
    assert!(call.ask("consult", AGENT, &caller).is_err());
}

#[test]
fn private_context_uses_only_the_reserved_pair_and_loses_access_on_abandonment() {
    use crate::transitions::private_execution::links::listeners;
    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    let call = Call::new();
    let consulted = call.consulted("connection-context");
    let record = consulted.reserve("consult-context");
    {
        let mut c = call.f.store.connection().unwrap();
        SQL.set(0);
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        let pair = listeners(&c, &call.f.cid, &record).unwrap();
        assert!(refused(listeners(&c, "another-room", &record)));
        assert!(refused(listeners(&c, &call.f.cid, "another-record")));
        c.trace(None);
        assert_eq!(SQL.get(), 0);
        let expected = consulted
            .private
            .each_ref()
            .map(|(pid, identity, epoch)| (identity, pid, epoch));
        assert_eq!(pair, serde_json::to_string(&expected).unwrap());
    }
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.open(&record, &held, || Ok(())).unwrap();
    consulted.abandon(&record, &held);
    drop(held);
    let c = call.f.store.connection().unwrap();
    assert!(refused(listeners(&c, &call.f.cid, &record)));
}

#[test]
fn mounted_private_floors_and_admission_exclusions_use_no_sql() {
    use crate::connection_control::private_consultation::replacement_lineage::floor;
    use crate::transitions::private_execution::floor::conflicts;
    thread_local! { static SQL: std::cell::Cell<u32> = const { std::cell::Cell::new(0) }; }
    let call = Call::new();
    let consulted = call.consulted("connection-private");
    let record = consulted.reserve("consult-private");
    let issuer = &consulted.private[0].1;
    let check = |open: bool| {
        let mut c = call.f.store.connection().unwrap();
        SQL.set(0);
        c.trace(Some(|_| SQL.set(SQL.get() + 1)));
        assert!(floor(&c, "unrelated").unwrap().is_none());
        let candidate = floor(&c, consulted.candidate).unwrap().unwrap();
        assert!(candidate.candidate);
        assert_eq!(candidate.record, record);
        assert_eq!(candidate.partner, consulted.primary);
        let primary = floor(&c, consulted.primary).unwrap();
        assert_eq!(primary.is_some(), open);
        if let Some(primary) = primary {
            assert!(!primary.candidate);
            assert_eq!(primary.record, record);
            assert_eq!(primary.partner, consulted.candidate);
            assert_eq!(primary.audience, candidate.audience);
        }
        assert!(floor(&c, consulted.retained).unwrap().is_none());
        for (id, blocked) in [
            (consulted.primary, open),
            (consulted.retained, open),
            (consulted.candidate, true),
            ("unrelated", false),
        ] {
            let denied =
                |op: &str, who: &str| conflicts(&c, id, op, who, None, None, false).unwrap();
            assert_eq!(denied("other", issuer), blocked);
            assert_eq!(denied("consult-private", "unrelated"), blocked);
            assert!(!denied("consult-private", issuer));
        }
        c.trace(None);
        assert_eq!(SQL.get(), 0);
    };
    check(false);
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.open(&record, &held, || Ok(())).unwrap();
    drop(held);
    check(true);
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.abandon(&record, &held);
    drop(held);
    check(false);
}

#[test]
fn uncertain_private_submission_still_reserves_the_held_remote() {
    use crate::transitions::private_execution::floor::conflicts;
    let call = Call::new();
    let consulted = call.consulted("connection-private");
    let record = consulted.reserve("uncertain-private");
    let held = call.f.controlled_conversation_writer(AGENT);
    consulted.open(&record, &held, || Ok(())).unwrap();
    consulted.begin(&record, &held);
    consulted.abandon(&record, &held);
    drop(held);
    let c = call.f.store.connection().unwrap();
    let denied =
        |id| conflicts(&c, id, "other", &consulted.private[0].1, None, None, false).unwrap();
    assert!(denied(consulted.retained));
    assert!(denied(consulted.primary));
    assert!(denied(consulted.candidate));
    assert!(!denied("unrelated"));
}
