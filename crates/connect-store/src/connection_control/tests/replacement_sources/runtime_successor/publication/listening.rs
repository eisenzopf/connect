//! Hearing a moved call is the new device's own permission, at every step of
//! the move. Replacing a person who listened never lends it.
use super::handoff::install;
use super::*;
use crate::NativeMediaOrigin;

fn hears(store: &Store, target: &NativeMediaOrigin, source: &NativeMediaOrigin) -> bool {
    store.try_native_media_read(target, Some(source)).is_ok()
        && install(store, target, source).is_ok_and(|route| route.admit().is_ok())
}

/// A two-person call whose connections are signed Session offers, and the
/// first person's next device.
async fn call() -> (Scene, Vec<crate::SessionOfferLease>) {
    let mut f = Fixture::new();
    for key in &mut f.keys[..2] {
        let identity = f.store.revalidate(key).unwrap().identity_id;
        *key = f
            .store
            .issue(&identity, listener(), crate::now() + 600)
            .unwrap()
            .id;
    }
    f.store.load_runtime_memberships().unwrap();
    f.store.endpoint_directory().unwrap();
    let mut offers = Vec::new();
    for i in 0..2 {
        let request = f.native_request_for(i, 600, &format!("call-{i}"));
        offers.push(f.signed_consultation_offer(i, &request).await);
    }
    f.engage_session();
    let target = (
        key(&f),
        endpoint(&f, vec!["audio".into()], "replacement"),
        "move-to-a-listening-device".into(),
    );
    let [moving, retained] = [0, 1].map(|i| offers[i].origin().clone());
    let scene = Scene::from_parts(f, moving, retained, listener(), target, 1);
    (scene, offers)
}

#[tokio::test]
async fn a_new_device_that_loses_the_listen_permission_during_its_move_never_hears_the_call() {
    for withdrawn in ["", "before the switch", "after the switch"] {
        let (mut scene, offers) = call().await;
        let _watch = scene.f.store.start_media_authorization_watcher().unwrap();
        let (old, retained) = (scene.source.clone(), scene.retained.clone());
        assert!(hears(&scene.f.store, &old, &retained));
        let draft = Move::accepted_after_handoff(&mut scene).await;
        let _writer = draft.db.clone();
        let candidate = draft.origin.clone();
        let device = scene.request.credentials[0].clone();
        assert!(!hears(&scene.f.store, &candidate, &retained));
        if withdrawn == "before the switch" {
            scene.f.drop_operation(&device, "stream.subscribe");
            // The person's old device keeps its own permission and the call.
            assert!(hears(&scene.f.store, &old, &retained));
        }
        let answer = draft.commit().await;
        let confirmed = candidate.confirm_runtime_successor(answer);
        offers[0].retire();
        let store = &scene.f.store;
        if withdrawn == "before the switch" {
            assert!(confirmed.is_err());
            assert!(!hears(store, &candidate, &retained), "{withdrawn}");
            continue;
        }
        confirmed.unwrap();
        let route = install(store, &candidate, &retained).unwrap();
        route.admit().unwrap();
        assert!(hears(store, &retained, &candidate));
        if withdrawn == "after the switch" {
            scene.f.drop_operation(&device, "stream.subscribe");
            assert!(route.admit().is_err() && !route.packet_epoch().current());
            assert!(!hears(store, &candidate, &retained), "{withdrawn}");
        }
    }
}

/// After the switch the old device may keep listening for a moment. The other
/// person's own permission to speak still governs what it hears: the change of
/// role ends the route at once, not the end of that moment.
#[tokio::test]
async fn an_old_device_that_still_listens_stops_with_the_other_persons_role() {
    let (mut scene, offers) = call().await;
    let _watch = scene.f.store.start_media_authorization_watcher().unwrap();
    let (old, retained) = (scene.source.clone(), scene.retained.clone());
    let draft = Move::accepted_after_handoff(&mut scene).await;
    let _writer = draft.db.clone();
    let candidate = draft.origin.clone();
    let answer = draft.commit().await;
    candidate.confirm_runtime_successor(answer).unwrap();
    let still_listening = install(&scene.f.store, &old, &retained).unwrap();
    let taken_over = install(&scene.f.store, &candidate, &retained).unwrap();
    for route in [&still_listening, &taken_over] {
        route.admit().unwrap();
        assert!(route.packet_epoch().current());
    }
    scene.role("stop-speaking", retained.participant_id(), "observer");
    for route in [&still_listening, &taken_over] {
        assert!(!route.packet_epoch().current());
        assert!(route.admit().is_err());
    }
    let store = &scene.f.store;
    assert!(!hears(store, &old, &retained) && !hears(store, &candidate, &retained));
    // Neither the old device nor anybody's place in the call ended.
    assert!(offers
        .iter()
        .all(|offer| offer.origin().session_offer_live() == Some(true)));
}

/// Core has switched, so the routes of the new device are registered, but the
/// move is not saved yet. They are refused until it is, and no longer.
#[tokio::test]
async fn a_route_asked_for_before_the_move_is_saved_is_granted_once_it_is() {
    let (mut scene, _offers) = call().await;
    let _watch = scene.f.store.start_media_authorization_watcher().unwrap();
    let retained = scene.retained.clone();
    let draft = Move::accepted_after_handoff(&mut scene).await;
    let _writer = draft.db.clone();
    let candidate = draft.origin.clone();
    let store = Arc::new(scene.f.store);
    // Nothing below writes, so only the saved move can ask for them again.
    let answer = draft.commit().await;
    let refused = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let hear = |target: &Arc<NativeMediaOrigin>, source: &Arc<NativeMediaOrigin>| {
        let (reader, to, from) = (Arc::downgrade(&store), target.clone(), source.clone());
        let refused = refused.clone();
        store
            .try_register_native_media_snapshot_for(target, Some(source), move || {
                let store = reader.upgrade().ok_or_else(crate::Error::forbidden)?;
                let read = store.try_native_media_read(&to, Some(&from));
                if read.as_ref().is_err_and(|error| error.code == "forbidden") {
                    refused.fetch_add(1, std::sync::atomic::Ordering::Release);
                }
                read
            })
            .unwrap()
    };
    let routes = [hear(&candidate, &retained), hear(&retained, &candidate)];
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        let until = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !done() {
            assert!(std::time::Instant::now() < until, "{what}");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    };
    wait("refused before the move is saved", &|| {
        refused.load(std::sync::atomic::Ordering::Acquire) == 2
    });
    assert!(routes.iter().all(|route| route.admit().is_err()));
    candidate.confirm_runtime_successor(answer).unwrap();
    wait("granted after the move is saved", &|| {
        routes.iter().all(|route| route.admit().is_ok())
    });
}
