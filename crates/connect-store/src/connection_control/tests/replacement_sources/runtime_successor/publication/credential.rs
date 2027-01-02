//! A device that joined by a move changes its credential like any other. The
//! call it took over, and the way it is retired, stay the same.
use super::*;
use crate::{AuthorityWait, NativeMediaOrigin, PeerCommand};
use std::{collections::BTreeMap, time::Duration};

/// Give the moved device's signing key to a fresh credential.
fn renew(s: &Scene, revision: u64) -> String {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
    let store = &s.f.store;
    let old = s.request.credentials.last().unwrap();
    let actor = store.revalidate(old).unwrap();
    let next = store
        .issue(&actor.identity_id, actor.scope.clone(), crate::now() + 900)
        .unwrap()
        .id;
    let (id, algorithm) = (&s.request.key_id, &s.request.algorithm);
    let key = store
        .resolve_peer_signing_key(old, "tnt_default", id, algorithm)
        .unwrap();
    store
        .execute_provisioning(
            &s.f.admin,
            ProvisioningCommand::SigningKey {
                operation_id: format!("moved-credential-{revision}"),
                identity_id: actor.identity_id,
                credential_id: next.clone(),
                device_id: s.request.device.id.clone(),
                key_id: id.clone(),
                algorithm: SigningAlgorithm::EdDSA,
                public_key: URL_SAFE_NO_PAD.encode(key.public_key),
                not_before: key.not_before,
                expires_at: key.expires_at,
                expected_revision: Some(revision),
            },
        )
        .unwrap();
    next
}

/// Every step a device takes to change its credential, or the refusal.
fn refresh(
    s: &mut Scene,
    old: &Arc<NativeMediaOrigin>,
    next: &str,
    id: &str,
) -> connect_protocol::Result<Arc<NativeMediaOrigin>> {
    let store = &s.f.store;
    let mut request = s.request.clone();
    request.command = PeerCommand::Binding;
    request.credentials = vec![s.request.credentials[0].clone(), next.into()];
    let (proof, plan) = store.admit_native_credential_refresh(
        &request,
        std::slice::from_ref(old),
        &AuthorityWait::new(Duration::from_secs(2)),
    )?;
    let renewed = plan.targets()[0].next().clone();
    let attempt = store.prepare_native_credential_refresh(&plan, &proof, id)?;
    store.begin_native_credential_refresh(&attempt, &plan, &proof)?;
    // Nothing may use the new signer before the adapter reports it.
    assert!(store.try_native_media_read(&renewed, None).is_err());
    assert_eq!(old.runtime_successor_current(), Some(true));
    let applied = attempt.applied(BTreeMap::from([(
        old.offer_record_id().into(),
        renewed.credential_epoch() + 1,
    )]))?;
    store.record_native_credential_refresh_applied(&applied)?;
    s.request.credentials = vec![next.into()];
    Ok(renewed)
}

async fn moved() -> (Scene, Arc<NativeMediaOrigin>) {
    let mut scene = Scene::new();
    let draft = Move::accepted(&mut scene).await;
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    (scene, origin)
}

#[tokio::test]
async fn a_moved_device_keeps_its_call_through_each_change_of_credential() {
    let (mut scene, first) = moved().await;
    let offers = |s: &Scene| {
        s.f.store
            .session_origins(&s.f.cid, &s.original.session)
            .unwrap()
    };
    let mut current = first.clone();
    for epoch in 1..=2 {
        let next = renew(&scene, epoch - 1);
        let before = scene.request.credentials[0].clone();
        let renewed = refresh(&mut scene, &current, &next, &format!("change-{epoch}")).unwrap();
        assert_eq!(renewed.credential_epoch(), epoch);
        // The old signer is finished, and its withdrawal ends nothing.
        assert_eq!(current.runtime_successor_current(), Some(false));
        assert!(scene.f.store.try_native_media_read(&current, None).is_err());
        scene.revoke(&before);
        assert_eq!(renewed.runtime_successor_current(), Some(true));
        assert_eq!(renewed.successor_stream_revision(), Some(5));
        let read = scene.f.store.try_native_media_read(&renewed, None).unwrap();
        assert_eq!(read.target().connection.generation, 2);
        let registered = offers(&scene);
        assert_eq!(registered.len(), 1);
        assert!(Arc::ptr_eq(&registered[0], &renewed));
        let owner = scene.f.store.require_runtime_owner().unwrap();
        let seen = owner
            .session_offers
            .observation_origin(renewed.connection_id())
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&seen, &renewed));
        current = renewed;
    }
    drop(first);
    // The physical end arrives with whichever signer is installed then.
    current.retire_runtime_successor();
    assert_eq!(current.runtime_successor_current(), Some(false));
    assert!(offers(&scene).is_empty());
    let owner = scene.f.store.require_runtime_owner().unwrap();
    assert!(owner
        .session_offers
        .observation_origin(current.connection_id())
        .unwrap()
        .is_none());
    assert!(owner
        .session_offers
        .successor_session(current.connection_id())
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_moved_device_cannot_change_to_a_credential_that_is_not_its_own() {
    let (mut scene, origin) = moved().await;
    // A sibling credential of the same person without this device's key.
    let owner = scene.original.owner.clone();
    let sibling = scene
        .f
        .store
        .issue(&owner, listener(), crate::now() + 600)
        .unwrap()
        .id;
    let refused = refresh(&mut scene, &origin, &sibling, "sibling").unwrap_err();
    assert_eq!(refused.code, "forbidden");
    let next = renew(&scene, 0);
    scene.revoke(&next);
    assert!(refresh(&mut scene, &origin, &next, "revoked").is_err());
    assert_eq!(origin.runtime_successor_current(), Some(true));
    // A finished device has nothing left to change.
    let next = renew(&scene, 1);
    origin.retire_runtime_successor();
    assert!(refresh(&mut scene, &origin, &next, "ended").is_err());
}

/// A restart of the network path and a change of credential use one slot, so
/// whichever comes second waits. An uncertain restart keeps the slot too.
#[tokio::test]
async fn a_change_of_credential_is_busy_while_a_network_restart_holds_the_connection() {
    let (mut scene, origin) = moved().await;
    let lifetime = scene
        .f
        .store
        .try_native_media_read(&origin, None)
        .unwrap()
        .target()
        .session_lifetime
        .clone();
    let next = renew(&scene, 0);
    lifetime.reserve_ice("restart", 5, i64::MAX).unwrap();
    let refused = refresh(&mut scene, &origin, &next, "during").unwrap_err();
    assert_eq!(refused.code, "authority-busy");

    // The restart settles, then another one starts under a prepared change.
    lifetime.release_ice("restart");
    let mut request = scene.request.clone();
    request.command = PeerCommand::Binding;
    request.credentials = vec![scene.request.credentials[0].clone(), next.clone()];
    let wait = AuthorityWait::new(Duration::from_secs(2));
    let (proof, plan) = scene
        .f
        .store
        .admit_native_credential_refresh(&request, std::slice::from_ref(&origin), &wait)
        .unwrap();
    let attempt = scene
        .f
        .store
        .prepare_native_credential_refresh(&plan, &proof, "before")
        .unwrap();
    lifetime.reserve_ice("second", 5, i64::MAX).unwrap();
    let refused = scene
        .f
        .store
        .begin_native_credential_refresh(&attempt, &plan, &proof)
        .unwrap_err();
    assert_eq!(refused.code, "authority-busy");
    drop((attempt, plan, proof));
    assert_eq!(origin.runtime_successor_current(), Some(true));
    lifetime.release_ice("second");

    let renewed = refresh(&mut scene, &origin, &next, "after").unwrap();
    assert_eq!(renewed.runtime_successor_current(), Some(true));
}
