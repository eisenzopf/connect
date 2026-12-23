//! Controlled Store mixed signal authority. No network delivery is claimed.
use super::*;
use crate::{InitialTelephoneMediaOrigin, InitialTelephoneSignalDirection::*};
use std::sync::Arc;

struct Ready(crate::InitialTelephoneReadyObservation);
impl crate::InitialTelephoneRuntimeObservation for Ready {
    fn observe(&self) -> connect_protocol::Result<crate::InitialTelephoneReadyObservation> {
        Ok(self.0.clone())
    }
}

pub(super) fn fixture() -> (
    Fixture,
    Arc<crate::NativeMediaOrigin>,
    Arc<InitialTelephoneMediaOrigin>,
) {
    let (f, native, phone) = commanded();
    (Arc::try_unwrap(f).ok().unwrap(), native, phone)
}

/// The same room with its Session command handler still installed.
fn commanded() -> (
    Arc<Fixture>,
    Arc<crate::NativeMediaOrigin>,
    Arc<InitialTelephoneMediaOrigin>,
) {
    let signal_fixture::Setup {
        f,
        native,
        invite: request,
        phone,
        ..
    } = signal_fixture::setup(true);
    let origin = f
        .store
        .prepare_initial_telephone(
            &f.keys[0],
            request,
            &f.pids[1],
            crate::InitialTelephonePolicy {
                endpoint_id: phone.expect("provisioned telephone"),
                endpoint_credential_id: f.keys[1].clone(),
                route_credential_id: f.admin.clone(),
                route_reference: "signal-trunk".into(),
                sip_authority: "127.0.0.1:5099".into(),
                timeout_seconds: 30,
            },
        )
        .unwrap();
    let allocation = Arc::new(
        f.store
            .begin_initial_telephone_allocation(&origin)
            .unwrap()
            .unwrap(),
    );
    f.store
        .record_initial_telephone_allocation(
            &allocation,
            "actual-sip-core",
            "actual-sip-call@fixture",
        )
        .unwrap();
    let signal = Arc::new(
        f.store
            .begin_initial_telephone_signaling(allocation)
            .unwrap()
            .unwrap(),
    );
    let captured = signal.capture_answer(signal.sip_call_id(), "opus").unwrap();
    let recorded = f.store.record_initial_telephone_answer(&captured).unwrap();
    let phone = recorded
        .media
        .expect(&format!("answer acceptance: {:?}", recorded.problem));
    f.store
        .record_initial_telephone_connected(
            phone.clone(),
            &Ready(crate::InitialTelephoneReadyObservation {
                runtime_connection_id: signal.runtime_connection_id().into(),
                call_id: signal.sip_call_id().into(),
                participant_id: f.pids[1].clone(),
                membership_epoch: 1,
                generation: 1,
                stream_revision: 1,
                participant_revision: 1,
                streams: vec!["telephone-audio".into()],
            }),
        )
        .unwrap();
    (f, native, phone)
}

/// A phone and its signed peer carry the same live Session roles as a public
/// native route. Either one's demotion or departure ends the installed pair.
#[test]
fn a_role_change_on_either_side_ends_an_installed_phone_route() {
    use connect_protocol::session_control::{Action, Request};
    for (side, removed) in [(0, false), (1, false), (0, true), (1, true)] {
        let (f, native, phone) = commanded();
        let _watcher = f.store.start_media_authorization_watcher().unwrap();
        let audio = crate::EstablishedRtpFormat::new("audio", "opus").unwrap();
        let alone = || {
            f.store
                .try_install_initial_sip_established(phone.clone(), None, |_, _| Ok(()))
                .unwrap()
        };
        let pair = || {
            f.store
                .try_install_initial_sip_established(
                    phone.clone(),
                    Some((&native, &audio)),
                    |_, _| Ok(()),
                )
                .unwrap()
        };
        let (single, both) = (alone(), pair());
        let (lone, paired) = (single.packet_epoch(), both.packet_epoch());
        assert!(single.admit().is_ok() && both.admit().is_ok());
        assert!(lone.current() && paired.current());
        let apply = |id: &str, action: Action| {
            let revision = f
                .store
                .session_view(&f.keys[2], &f.cid, "session")
                .unwrap()
                .topology_revision;
            f.store
                .run_routed_session_command(
                    &f.keys[if removed { side } else { 0 }],
                    Request {
                        operation_id: id.into(),
                        conversation_id: f.cid.clone(),
                        session_id: "session".into(),
                        by_participant: None,
                        expected_revision: Some(revision),
                        action,
                    },
                )
                .unwrap();
        };
        let participant_id = f.pids[side].clone();
        if removed {
            apply(
                "leave",
                Action::Leave {
                    participant_id: participant_id.clone(),
                },
            );
        } else {
            apply(
                "demote",
                Action::Role {
                    participant_id: participant_id.clone(),
                    role: "observer".into(),
                },
            );
        }
        assert!(!paired.current(), "side {side} kept its queued pair");
        assert!(both.admit().is_err() && both.is_terminal());
        // Only the phone's own change reaches a route without the peer.
        assert_eq!(lone.current(), side == 0, "side {side} removed {removed}");
        assert_eq!(single.admit().is_ok(), side == 0);
        if !removed {
            assert!(pair().admit().is_ok(), "the new role may still listen");
            apply(
                "restore",
                Action::Role {
                    participant_id,
                    role: "participant".into(),
                },
            );
            assert!(!paired.current() && both.admit().is_err());
        }
    }
}
/// The person on the device starts a private consultation while the phone is
/// in the public call. The commit that opens it ends the pair in both
/// directions, before the engine has moved anybody. If that move then fails
/// or stays unclear, the phone still hears nothing of the private talk.
#[test]
fn an_open_private_consultation_ends_the_callers_installed_phone_route() {
    use crate::transitions::private_execution::fixture::Consulted;
    let (f, native, phone) = commanded();
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    let audio = crate::EstablishedRtpFormat::new("audio", "opus").unwrap();
    let pair = || {
        f.store.try_install_initial_sip_established(
            phone.clone(),
            Some((&native, &audio)),
            |_, _| Ok(()),
        )
    };
    let both = pair().unwrap();
    let heard = both.packet_epoch();
    assert!(both.admit().is_ok() && heard.current());
    let member = |of: usize| {
        let identity = f.store.revalidate(&f.keys[of]).unwrap().identity_id;
        (f.pids[of].clone(), identity, 1)
    };
    let consulted = Consulted {
        store: &f.store,
        key: &f.keys[0],
        conversation: &f.cid,
        session: "session",
        private: [member(0), member(2)],
        primary: native.connection_id(),
        retained: phone.connection_id(),
        candidate: "connection-consulted",
    };
    let record = consulted.reserve("consult");
    let held = f.controlled_conversation_writer(0);
    let refusal = consulted.open(&record, &held, || Err(Error::forbidden()));
    assert_eq!(refusal.unwrap_err().code, "forbidden");
    assert!(heard.current(), "a refused opening changes nothing");
    consulted
        .open(&record, &held, || {
            assert!(heard.current());
            Ok(())
        })
        .unwrap();
    assert!(!heard.current(), "the phone still hears the private talk");
    assert!(both.admit().is_err());
    consulted.begin(&record, &held);
    drop(held);
    assert!(pair().is_err(), "nor by a new route");
    // The engine never answered: an unclear start stays private.
    let held = f.controlled_conversation_writer(0);
    consulted.abandon(&record, &held);
    drop(held);
    assert!(pair().is_err() && !heard.current());
}

#[test]
fn selected_initial_sip_pair_keeps_its_packet_epoch_when_its_receive_revision_is_recorded() {
    let (f, native, phone) = fixture();
    let ready = Ready(crate::InitialTelephoneReadyObservation {
        runtime_connection_id: phone.runtime_connection_id().into(),
        call_id: phone.sip_call_id().into(),
        participant_id: phone.source().target.participant_id.clone(),
        membership_epoch: phone.source().target.membership_epoch,
        generation: 1,
        stream_revision: 2,
        participant_revision: 1,
        streams: vec!["telephone-audio".into()],
    });
    let store = Arc::new(f.store);
    use event_listener::Listener;
    // Registration is intentionally nonblocking. Enroll before the watcher
    // takes its first registry lock, then observe its first publication.
    let pair = store
        .try_register_initial_telephone_media_snapshot(phone.clone(), Some(native.clone()))
        .unwrap();
    let published = pair.changes();
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        assert!(published
            .wait_timeout(std::time::Duration::from_secs(2))
            .is_some());
        let packet = pair.admit().unwrap();
        assert_eq!(
            packet.native().unwrap().target().runtime_connection_id,
            native.runtime_connection_id()
        );
        let epoch = packet.packet_epoch();
        store
            .record_initial_telephone_receive_projection(phone.clone(), &f.pids[0], 1, &ready)
            .unwrap();
        for _ in 0..32 {
            assert!(epoch.current() && pair.admit().unwrap().current());
        }
    }));
    watcher.shutdown().unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

pub(super) fn operations(f: &Fixture, actor: usize, names: &[&str]) {
    let id = &f.keys[actor];
    let prior = f.store.revalidate(id).unwrap();
    let admin = f.store.revalidate(&f.admin).unwrap();
    let operations: Vec<String> = names.iter().map(|s| (*s).into()).collect();
    f.store
        .set_credential_operations_for_test(&admin, &prior.identity_id, id, &operations)
        .unwrap();
    let current = f.store.revalidate(id).unwrap();
    assert_eq!(current.identity_id, prior.identity_id);
    assert_eq!(current.scope.operations, operations);
    assert_eq!(current.scope.recipients, prior.scope.recipients);
    assert_eq!(current.expires_at, prior.expires_at);
}

#[test]
fn sip_native_media_pair_uses_observers_and_keeps_both_current_identity_fences() {
    let (f, native, phone) = fixture();
    drop(
        f.store
            .try_initial_telephone_native_read(phone.clone(), native.clone())
            .unwrap(),
    );
    let identities: Vec<_> = f.keys[..2]
        .iter()
        .map(|key| f.store.revalidate(key).unwrap().identity_id)
        .collect();
    let command = f.store.connection().unwrap();
    let read = f
        .store
        .try_initial_telephone_native_read(phone, native)
        .unwrap();
    assert!(read.current() && read.phone().is_connected());
    for identity in &identities {
        let scopes =
            [crate::AuthorityScope::identity(identity, crate::AuthorityMode::Write).unwrap()];
        assert_eq!(
            f.store.try_acquire_authority(&scopes).unwrap_err().code,
            "authority-busy"
        );
    }
    // Returned pair custody contains no SQL observer or command mutex.
    let observation = f.store.packet_connections.observe().unwrap();
    let observers: Vec<_> = (0..crate::packet_observation::OBSERVERS)
        .map(|_| f.store.try_packet_connection(&observation).unwrap())
        .collect();
    assert_eq!(observers.len(), crate::packet_observation::OBSERVERS);
    drop(observers);
    drop(read);
    for identity in &identities {
        let scopes =
            [crate::AuthorityScope::identity(identity, crate::AuthorityMode::Write).unwrap()];
        drop(f.store.try_acquire_authority(&scopes).unwrap());
    }
    drop(command);
}

#[test]
fn sip_native_media_pair_refuses_observer_exhaustion_and_rechecks_withdrawal() {
    let (f, native, phone) = fixture();
    let observation = f.store.packet_connections.observe().unwrap();
    let observers: Vec<_> = (0..crate::packet_observation::OBSERVERS)
        .map(|_| f.store.try_packet_connection(&observation).unwrap())
        .collect();
    assert_eq!(
        f.store
            .try_initial_telephone_native_read(phone.clone(), native.clone())
            .unwrap_err()
            .code,
        "authority-busy"
    );
    drop(observers);
    drop(
        f.store
            .try_initial_telephone_native_read(phone.clone(), native.clone())
            .unwrap(),
    );
    f.store
        .revoke(&f.store.revalidate(&f.admin).unwrap(), &f.keys[1])
        .unwrap();
    let command = f.store.connection().unwrap();
    assert!(f
        .store
        .try_initial_telephone_native_read(phone, native)
        .is_err());
    drop(command);
}

#[test]
fn sip_native_signal_pair_requires_opposite_named_permissions_without_media_grants() {
    let (f, native, phone) = fixture();
    for direction in [FromTelephone, ToTelephone] {
        let (phone_permission, native_permission) = match direction {
            FromTelephone => ("dtmf.send", "dtmf.receive"),
            ToTelephone => ("dtmf.receive", "dtmf.send"),
        };
        operations(&f, 0, &[native_permission]);
        operations(&f, 1, &[phone_permission]);
        let read = f
            .store
            .try_initial_telephone_native_signal_read(phone.clone(), native.clone(), direction)
            .unwrap();
        assert!(read.current());
        assert_eq!(read.phone().direction(), direction);
        assert_eq!(read.phone().member().participant_id, f.pids[1]);
        assert_eq!(read.native().target().connection.participant_id, f.pids[0]);
        assert!(read.expires_at() <= crate::now() + 30);
        drop(read);
        assert!(f.store.try_native_media_read(&native, None).is_err());
        assert!(f
            .store
            .try_initial_telephone_media_read(phone.clone())
            .is_err());
        operations(&f, 0, &[phone_permission]);
        assert!(f
            .store
            .try_initial_telephone_native_signal_read(phone.clone(), native.clone(), direction)
            .is_err());
        operations(&f, 0, &[native_permission]);
        operations(&f, 1, &[native_permission]);
        assert!(f
            .store
            .try_initial_telephone_native_signal_read(phone.clone(), native.clone(), direction)
            .is_err());
    }
}

#[test]
fn sip_native_signal_pair_holds_both_identity_fences_and_queues_no_reader() {
    let (f, native, phone) = fixture();
    let read = f
        .store
        .try_initial_telephone_native_signal_read(phone.clone(), native.clone(), ToTelephone)
        .unwrap();
    for key in &f.keys[..2] {
        let identity = f.store.revalidate(key).unwrap().identity_id;
        let scopes =
            [crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap()];
        assert!(f.store.try_acquire_authority(&scopes).is_err());
    }
    drop(read);
    for key in &f.keys[..2] {
        let identity = f.store.revalidate(key).unwrap().identity_id;
        let scopes =
            [crate::AuthorityScope::identity(&identity, crate::AuthorityMode::Write).unwrap()];
        assert!(f.store.try_acquire_authority(&scopes).is_ok());
    }
    operations(&f, 1, &[]);
    assert!(f
        .store
        .try_initial_telephone_native_signal_read(phone, native, ToTelephone)
        .is_err());
}

#[test]
fn sip_native_signal_pair_rechecks_native_physical_authority_and_both_recipient_ceilings() {
    for fault in [
        "native-recipients",
        "phone-recipients",
        "native-device",
        "native-key",
        "native-credential",
        "native-generation",
        "native-member",
        "native-endpoint",
    ] {
        let (f, native, phone) = fixture();
        let writer = f.controlled_conversation_writer(0);
        let c = f.store.connection_with_authority(&writer).unwrap();
        match fault {
            "native-recipients" => c.execute("UPDATE credentials SET recipients='[]' WHERE id=?1", [&f.keys[0]]),
            "phone-recipients" => c.execute("UPDATE credentials SET recipients='[]' WHERE id=?1", [&f.keys[1]]),
            "native-device" => c.execute("UPDATE devices SET revoked=1 WHERE id=(SELECT device_id FROM endpoints WHERE id=?1)", [&f.endpoints[0]]),
            "native-key" => c.execute("UPDATE peer_signing_keys SET revoked=1 WHERE key_id=(SELECT key_id FROM connection_offers WHERE connection_id=?1)", [native.connection_id()]),
            "native-credential" => c.execute("UPDATE credentials SET revoked=1 WHERE id=?1", [&f.keys[0]]),
            "native-generation" => c.execute("UPDATE connections SET generation=generation+1 WHERE id=?1", [native.connection_id()]),
            "native-member" => c.execute("UPDATE participants SET active=0 WHERE participant_id=?1", [&f.pids[0]]),
            "native-endpoint" => c.execute("UPDATE endpoints SET verification_state='revoked' WHERE id=?1", [&f.endpoints[0]]),
            _ => unreachable!(),
        }.unwrap();
        drop(c);
        drop(writer);
        for direction in [FromTelephone, ToTelephone] {
            assert!(
                f.store
                    .try_initial_telephone_native_signal_read(
                        phone.clone(),
                        native.clone(),
                        direction
                    )
                    .is_err(),
                "{fault} {direction:?}"
            );
        }
    }
}
