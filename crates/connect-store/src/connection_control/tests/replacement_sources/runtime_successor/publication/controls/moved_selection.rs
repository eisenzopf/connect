//! A newly activated Session publisher joins after a real durable replacement.
//! Exercise the same signed selection and format installation as the media adapter.
use super::*;

#[tokio::test]
async fn selected_audio_requires_the_current_moved_receiver_and_exact_session_sender() {
    let mut s = scene();
    let _watcher = s.f.store.start_media_authorization_watcher().unwrap();
    let draft = Move::accepted(&mut s).await;
    let writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();

    let (tenant, retained) = (s.original.tenant.clone(), s.original.retained_owner.clone());
    let principal = writer
        .read(move |tx| {
            let tenant = tx.tenant_by_id(&tenant)?.unwrap();
            Ok(tx.principal_by_id(tenant, &retained)?.unwrap())
        })
        .await
        .unwrap()
        .value;
    let store = &s.f.store;
    let lease =
        s.f.activate_enrolled(&writer, principal, 1, "public-sender")
            .await;
    let source = lease.origin();
    let signed = request(&s, Command::Subscribe);
    let proof = grant(&s, &signed).unwrap().unwrap();
    let control = store.prepare_session_control(&proof).unwrap();
    assert_eq!(control.reference().unwrap().generation, 2);
    assert!(Arc::ptr_eq(control.origin(), &origin));
    let _reserved = control.reserve(store, &proof).unwrap();
    let _occupied = store.connection().unwrap();
    control
        .validate_selection_sources(store, &proof, None, &["audio".into()])
        .unwrap();
    let (listener, peers) = control.selection_reads(store, &proof, None).unwrap();
    assert_eq!(peers.len(), 1);
    let (publisher, read) = &peers[0];
    assert!(Arc::ptr_eq(source, publisher));
    let audio = |codec| {
        std::collections::BTreeSet::from(
            [crate::EstablishedRtpFormat::new("audio", codec).unwrap()],
        )
    };
    let formats = crate::EstablishedRtpFootprint {
        target: audio("opus"),
        source: Some(audio("opus")),
    };
    let install = |target: &NativeMediaOrigin,
                   from: &NativeMediaOrigin,
                   read: &crate::NativeMediaRead,
                   formats: &crate::EstablishedRtpFootprint| {
        store.try_install_native_selected_rtp_with_read(
            target,
            Some(from),
            read,
            formats,
            |facts| {
                assert!(facts.permits_subscriptions());
                Ok(())
            },
        )
    };
    assert!(install(source, &origin, read, &formats).is_err());
    assert!(install(&s.source, source, read, &formats).is_err());
    assert!(install(&origin, &s.retained, read, &formats).is_err());
    assert!(install(&origin, source, &listener, &formats).is_err());
    let wrong = crate::EstablishedRtpFootprint {
        target: audio("unnegotiated"),
        ..formats.clone()
    };
    assert!(install(&origin, source, read, &wrong).is_err());
    let live = install(&origin, source, read, &formats)
        .expect("R1 to generation-two successor selected audio");
    live.admit().unwrap();
    origin.retire_runtime_successor();
    assert!(install(&origin, source, read, &formats).is_err());
    assert!(
        live.admit().is_err(),
        "a retired generation-two receiver may not hear a later packet"
    );
}
