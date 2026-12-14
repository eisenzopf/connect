//! Independent control of current mutual sender eligibility on the real index.
use super::*;
use connect_protocol::native_streams::{Command, Intent};
use std::time::Duration;

#[tokio::test]
async fn only_current_other_publishers_and_receiver_survives_compatible_role_promotion() {
    let mut f = Fixture::new();
    for actor in 0..2 {
        let identity = f.store.revalidate(&f.keys[actor]).unwrap().identity_id;
        let mut scope = Scope::collaboration(vec!["*".into()]);
        scope.operations.push("stream.subscribe".into());
        f.keys[actor] = f
            .store
            .issue(&identity, scope, crate::now() + 600)
            .unwrap()
            .id;
    }
    let db = open(&f);
    let _watcher = f.store.start_media_authorization_watcher().unwrap();
    f.store.bind_session_writer(&db).unwrap();
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let (host, guest) = db
        .write(|tx| {
            let tenant = tx.provision_tenant("tenant")?;
            Ok((
                tx.provision_principal(tenant, "host")?,
                tx.provision_principal(tenant, "guest")?,
            ))
        })
        .await
        .unwrap()
        .value;
    let (host, mut request_h) = role_wake::activate_signed(&f, &db, host, 0).await;
    let (guest, mut request_g) = role_wake::activate_signed(&f, &db, guest, 1).await;
    let rev = f
        .store
        .try_native_media_read(host.origin(), None)
        .unwrap()
        .target()
        .session
        .session
        .topology_revision;
    let mut outcomes = Vec::new();
    for (step, role_name) in ["speaker", "observer", "speaker"].into_iter().enumerate() {
        if step != 0 {
            role(&f, rev + (step as u64) - 1, role_name);
        }
        for (idx, lease, signed, other) in [
            (0, &host, &mut request_h, &guest),
            (1, &guest, &mut request_g, &host),
        ] {
            let origin = lease.origin();
            let wire = Intent {
                command: Command::Subscribe,
                operation_id: format!("subscribe-{idx}-{step}"),
                session_id: origin.session_id().into(),
                conversation_id: origin.conversation_id().into(),
                connection_id: origin.connection_id().into(),
                by_participant: None,
                expected_revision: Some(1),
                payload: serde_json::json!({"subscriptions":[{"strm_id":"remote-audio"}]}),
            };
            signed.command = crate::PeerCommand::NativeStream(wire.clone());
            let grant = |saved| {
                f.store
                    .admit_session_control_peer(
                        signed,
                        &crate::AuthorityWait::new(Duration::from_secs(1)),
                        saved,
                    )
                    .unwrap()
                    .unwrap()
            };
            let proof = grant(None);
            let prepared = f.store.prepare_session_control(&proof).unwrap();
            let slot = prepared.reserve(&f.store, &proof).unwrap();
            let saved = crate::RuntimeOffer {
                observed_generation: None,
                command: crate::RuntimeConnectionCommand::Subscribe(
                    prepared.audience().request_digest(),
                ),
                tenant: prepared.tenant().into(),
                owner: prepared.owner().into(),
                durable_keys: prepared.keys(),
                operation: wire.operation_id.clone(),
                record: format!("subscription-{idx}-{step}"),
                conversation: wire.conversation_id.clone(),
                session: wire.session_id.clone(),
                source: wire.connection_id.clone(),
                participant: origin.participant_id().into(),
                epoch: origin.membership_epoch(),
                accepted_revision: 1,
                audience: Some(prepared.audience().clone()),
            };
            let resumed = grant(Some(&saved));
            let _occupied = f.store.connection().unwrap();
            for (fresh, receipt) in [(&proof, None), (&resumed, Some(&saved))] {
                let (listener, sources) =
                    prepared.selection_reads(&f.store, fresh, receipt).unwrap();
                assert!(listener.current() && listener.permits_subscriptions());
                assert!(sources
                    .iter()
                    .all(|(_, read)| read.current() && read.permits_subscriptions()));
                if let Some((publisher, pair)) =
                    sources.iter().find(|(s, _)| Arc::ptr_eq(s, other.origin()))
                {
                    let audio = |codec| {
                        std::collections::BTreeSet::from([crate::EstablishedRtpFormat::new(
                            "audio", codec,
                        )
                        .unwrap()])
                    };
                    let pair_formats = crate::EstablishedRtpFootprint {
                        target: audio("opus"),
                        source: Some(audio("opus")),
                    };
                    let install =
                        |a: &crate::NativeMediaOrigin,
                         b: &crate::NativeMediaOrigin,
                         read: &crate::NativeMediaRead,
                         footprint: &crate::EstablishedRtpFootprint| {
                            f.store.try_install_native_selected_rtp_with_read(
                                a,
                                Some(b),
                                read,
                                footprint,
                                |facts| {
                                    assert!(facts.permits_subscriptions());
                                    Ok(())
                                },
                            )
                        };
                    assert!(install(publisher, origin, pair, &pair_formats).is_err());
                    assert!(install(origin, publisher, &listener, &pair_formats).is_err());
                    let wrong = crate::EstablishedRtpFootprint {
                        source: Some(audio("unnegotiated")),
                        ..pair_formats.clone()
                    };
                    assert!(install(origin, publisher, pair, &wrong).is_err());
                    let active = install(origin, publisher, pair, &pair_formats).expect(
                        "the exact current sender and receiver must install their selected audio",
                    );
                    active.admit().unwrap();
                    let publish = crate::EstablishedRtpFootprint {
                        target: audio("opus"),
                        source: None,
                    };
                    if listener.target().presence_role != "observer" {
                        f.store
                            .try_install_native_selected_rtp_with_read(
                                origin,
                                None,
                                &listener,
                                &publish,
                                |_| Ok(()),
                            )
                            .unwrap()
                            .admit()
                            .unwrap();
                    }
                }
                let mutual = sources.iter().any(|(s, _)| Arc::ptr_eq(s, other.origin()));
                let own = sources.iter().any(|(s, _)| Arc::ptr_eq(s, origin));
                let expected = idx == 1 || role_name != "observer";
                outcomes.push((step, idx, receipt.is_some(), own, mutual, expected));
            }
            drop(slot);
            assert!(prepared
                .selection_reads(&f.store, &resumed, Some(&saved))
                .is_err());
        }
    }
    assert_eq!(outcomes.len(), 12);
    eprintln!("(phase,receiver,resumed,self,other,expected_other) {outcomes:?}");
    assert!(
        outcomes
            .iter()
            .all(|(_, _, _, own, other, expected)| !*own && other == expected),
        "The receiver may only select current other publishers"
    );
}
