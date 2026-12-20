use super::*;
use crate::changed_rows::Changed as _;
use crate::{AuthorityMode, AuthorityScope, AuthorityWait, InitialTelephonePacketPhase};
use std::time::{Duration, Instant};
// Cold enrollment may contend with the shared watcher before inserting any slot.
// Retry only that effect-free refusal, retaining the exact original origins and
// a fixed setup cutoff. Packet admission assertions never use this helper.
fn enroll<T>(until: Instant, mut register: impl FnMut() -> connect_protocol::Result<T>) -> T {
    loop {
        assert!(Instant::now() < until, "snapshot enrollment deadline");
        match register() {
            Ok(snapshot) => return snapshot,
            Err(error) if error.code == "authority-busy" => {
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("snapshot enrollment refused: {}", error.code),
        }
    }
}

#[test]
fn installed_initial_sip_survives_held_control_and_only_committed_route_revoke_retires_it() {
    let f = Fixture::new();
    let phone = connected(&f);
    let cid = phone.source().conversation_id.clone();
    let store = Arc::new(f.store);
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let installed = enroll(Instant::now() + Duration::from_secs(2), || {
            store.try_install_initial_sip_established(phone.clone(), None, |read, native| {
                assert!(native.is_none() && read.is_connected());
                Ok(read.role().to_owned())
            })
        });
        let epoch = installed.packet_epoch();
        let role = installed.admit().unwrap().clone();
        assert!(installed.expires_at() > crate::now() + 30);
        let guards = [
            AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap(),
            AuthorityScope::identity(&phone.source().route_owner_id, AuthorityMode::Write).unwrap(),
        ];
        let held = store
            .acquire_authority(&guards, &AuthorityWait::new(Duration::from_secs(2)))
            .unwrap();
        {
            let _sql = store.connection().unwrap();
            let observation = store.packet_connections.observe().unwrap();
            let _no_packet_sql = (0..crate::packet_observation::OBSERVERS)
                .map(|_| store.try_packet_connection(&observation).unwrap())
                .collect::<Vec<_>>();
            for _ in 0..32 {
                assert!(epoch.current());
                assert_eq!(installed.admit().unwrap(), &role);
            }
        }
        {
            let mut sql = store.connection_with_authority(&held).unwrap();
            let tx = sql.transaction().unwrap();
            assert_eq!(
                tx.execute(
                    "UPDATE credentials SET revoked=1 WHERE id=?1",
                    [&f.policy.route_credential_id]
                )
                .unwrap(),
                1
            );
            assert!(epoch.current());
            tx.rollback().unwrap();
        }
        assert!(epoch.current() && !installed.is_terminal());
        {
            let sql = store.connection_with_authority(&held).unwrap();
            assert_eq!(
                sql.execute(
                    "UPDATE credentials SET revoked=1 WHERE id=?1",
                    [&f.policy.route_credential_id]
                )
                .unwrap(),
                1
            );
        }
        assert!(!epoch.current() && installed.is_terminal() && installed.admit().is_err());
    }));
    watcher.shutdown().unwrap();
    if let Err(failure) = result {
        std::panic::resume_unwind(failure);
    }
}

#[test]
fn installed_initial_sip_reauthorizes_role_and_fences_only_loss_of_its_selected_codec() {
    let f = Fixture::new();
    let phone = connected(&f);
    let mut watcher = f.store.start_media_authorization_watcher().unwrap();
    let observed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let install = || {
            f.store
                .try_install_initial_sip_established(phone.clone(), None, |read, _| {
                    Ok(read.role().to_owned())
                })
        };
        let first = enroll(Instant::now() + Duration::from_secs(2), install);
        let first_epoch = first.packet_epoch();
        let sql = change_connection(&f, &[1], true);
        sql.execute(
            "UPDATE session_participants SET role='observer' WHERE session_id=?1 AND participant_id=?2",
            params![f.request.session_id, f.parts[1]],
        ).changed();
        drop(sql);
        assert!(!first_epoch.current() && first.is_terminal());
        let second = enroll(Instant::now() + Duration::from_secs(2), install);
        assert_eq!(second.admit().unwrap(), "observer");
        let second_epoch = second.packet_epoch();
        let apply_codecs = |audio: &str| {
            let sql = change_connection(&f, &[1], true);
            sql.execute(
                "UPDATE session_presence_capabilities SET capabilities_json=?3 WHERE session_id=?1 AND participant_id=?2",
                params![f.request.session_id, f.parts[1], audio],
            ).changed();
        };
        apply_codecs(r#"{"audio":["g.711-mu","g.711-a"]}"#);
        apply_codecs(r#"{"audio":["g.711-mu"]}"#);
        assert!(second_epoch.current());
        apply_codecs(r#"{"audio":["g.711-a"]}"#);
        assert!(!second_epoch.current() && second.is_terminal());
        apply_codecs(r#"{"audio":["g.711-mu"]}"#);
        let restored = enroll(Instant::now() + Duration::from_secs(2), install);
        assert!(restored.packet_epoch().current());
        assert!(!first_epoch.current() && !second_epoch.current());
    }));
    watcher.shutdown().unwrap();
    if let Err(failure) = observed {
        std::panic::resume_unwind(failure);
    }
}

#[test]
fn ordinary_initial_sip_snapshot_keeps_connected_owner_without_packet_sql_or_idle_fence() {
    let f = Fixture::new();
    let phone = connected(&f);
    let expected = f
        .store
        .try_initial_telephone_media_read(phone.clone())
        .unwrap();
    let may_receive = expected.may_receive();
    let expected_generation = expected.member().membership_epoch;
    drop(expected);
    let cid = phone.source().conversation_id.clone();
    let store = Arc::new(f.store);
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let setup_until = Instant::now() + Duration::from_secs(2);
        let snapshot = enroll(setup_until, || {
            store.try_register_initial_telephone_media_snapshot(phone.clone(), None)
        });
        let until = Instant::now() + Duration::from_secs(2);
        let read = loop {
            match snapshot.admit() {
                Ok(read) => break read,
                Err(e) if e.code == "authority-busy" && Instant::now() < until => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                Err(e) => panic!("ordinary snapshot: {}", e.code),
            }
        };
        assert_eq!(read.phase(), InitialTelephonePacketPhase::Ordinary);
        assert!(read.phone().is_connected() && !read.phone().is_private_audio());
        assert_eq!(read.phone().member().membership_epoch, expected_generation);
        assert_eq!(read.phone().may_receive(), may_receive);
        let original = read.packet_epoch();
        {
            let _sql = store.connection().unwrap();
            let observation = store.packet_connections.observe().unwrap();
            let _observers = (0..crate::packet_observation::OBSERVERS)
                .map(|_| store.try_packet_connection(&observation).unwrap())
                .collect::<Vec<_>>();
            for _ in 0..32 {
                assert!(snapshot.admit().unwrap().current());
            }
        }
        drop(read);
        let writer = store
            .acquire_authority(
                &[AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_secs(2)),
            )
            .unwrap();
        assert!(!original.current() && snapshot.admit().is_err());
        drop(writer);
        drop(snapshot);
    }));
    watcher.shutdown().unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

#[test]
fn original_receive_receipt_preserves_admitted_audio_and_respects_real_revocation() {
    let f = Fixture::new();
    let phone = connected(&f);
    let participant = f.parts[0].clone();
    let ready = ReadyFixture(InitialTelephoneReadyObservation {
        runtime_connection_id: phone.runtime_connection_id().into(),
        call_id: phone.sip_call_id().into(),
        participant_id: phone.source().target.participant_id.clone(),
        membership_epoch: phone.source().target.membership_epoch,
        generation: 1,
        stream_revision: 2,
        participant_revision: 1,
        streams: vec!["telephone-audio".into()],
    });
    let cid = phone.source().conversation_id.clone();
    let store = Arc::new(f.store);
    let mut watcher = store.start_media_authorization_watcher().unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let until = Instant::now() + Duration::from_secs(2);
        let route = enroll(until, || {
            store.try_register_initial_telephone_media_snapshot(phone.clone(), None)
        });
        let packet = enroll(until, || route.admit());
        let epoch = packet.packet_epoch();
        let shared = store
            .acquire_authority(
                &[AuthorityScope::conversation(&cid, AuthorityMode::Read).unwrap()],
                &AuthorityWait::new(Duration::from_secs(2)),
            )
            .unwrap();
        for _ in 0..2 {
            store.record_initial_telephone_receive_projection(phone.clone(), &participant, 1, &ready)
                .expect("recording an installed original subscription must coexist with its active media readers");
            assert!(packet.current() && epoch.current());
            for _ in 0..32 {
                assert!(route.admit().unwrap().current());
            }
        }
        drop(shared);
        drop(packet);
        let _revoked = store
            .acquire_authority(
                &[AuthorityScope::conversation(&cid, AuthorityMode::Write).unwrap()],
                &AuthorityWait::new(Duration::from_secs(2)),
            )
            .unwrap();
        assert!(!epoch.current() && route.admit().is_err());
    }));
    watcher.shutdown().unwrap();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
