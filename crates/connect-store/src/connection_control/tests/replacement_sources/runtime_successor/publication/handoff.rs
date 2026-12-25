//! A device change after a completed public handoff. Every connection is a
//! signed Session offer, as in the service, so packet grants need no SQL row.
use super::*;
use crate::connection_control::tests::{handoff_order, handoff_reads, handoff_roles};
use connect_protocol::transitions::OutgoingDisposition;

struct HandedOver {
    scene: Scene,
    /// The outgoing observer, the retained publisher, the promoted publisher.
    sources: Vec<Arc<NativeMediaOrigin>>,
    offers: Vec<crate::SessionOfferLease>,
}

impl HandedOver {
    /// `order` seats the people as outgoing, retained and incoming. Person 0
    /// then moves to a device whose credential has exactly `scope`.
    async fn new(order: [usize; 3], scope: Scope) -> Self {
        let mut f = Fixture::new();
        for key in &mut f.keys[..3] {
            let identity = f.store.revalidate(key).unwrap().identity_id;
            let mut scope = listener();
            scope.operations.push("session.handoff".into());
            *key = f
                .store
                .issue(&identity, scope, crate::now() + 600)
                .unwrap()
                .id;
        }
        f.store.load_runtime_memberships().unwrap();
        f.store.endpoint_directory().unwrap();
        let mut offers = Vec::new();
        for i in 0..3 {
            let request = f.native_request_for(i, 600, &format!("call-{i}"));
            offers.push(f.signed_consultation_offer(i, &request).await);
        }
        let sources = order.map(|i| offers[i].origin().clone()).to_vec();
        f.engage_session();
        let disposition = OutgoingDisposition::Observe;
        let revision = f.runtime_session().session.topology_revision;
        let command = handoff_reads::command(&f, &sources, disposition, revision);
        f.store
            .admit_transition_command(&f.keys[0], command.clone())
            .unwrap();
        let handoff = f.store.native_handoff_origin(&f.keys[0], command).unwrap();
        let receipt = handoff_roles::capture(&f, &sources, &handoff, disposition);
        f.store.complete_native_handoff(&receipt).unwrap().unwrap();

        let target = (
            key(&f),
            endpoint(&f, vec!["audio".into()], "replacement"),
            "device-after-public-handoff".into(),
        );
        let moving = offers[0].origin().clone();
        let scene = Scene::from_parts(f, moving, sources[1].clone(), scope, target, 1);
        Self {
            scene,
            sources,
            offers,
        }
    }
}

pub(super) fn install(
    store: &Store,
    target: &NativeMediaOrigin,
    source: &NativeMediaOrigin,
) -> crate::Result<crate::NativeEstablishedMedia<i64>> {
    let audio =
        std::collections::BTreeSet::from([
            crate::EstablishedRtpFormat::new("audio", "opus").unwrap()
        ]);
    let formats = crate::EstablishedRtpFootprint {
        target: audio.clone(),
        source: Some(audio),
    };
    store.try_install_native_selected_rtp(target, Some(source), &formats, |facts| {
        Ok(facts.expires_at())
    })
}

#[tokio::test]
async fn replacement_after_settled_handoff_carries_only_exact_predecessor_directions() {
    let mut scope = listener();
    scope.operations.push("session.handoff".into());
    assert!(scope.operations.iter().any(|s| s == "session.observation"));
    let HandedOver {
        mut scene,
        sources,
        offers,
    } = HandedOver::new([2, 1, 0], scope).await;
    let _watch = scene.f.store.start_media_authorization_watcher().unwrap();
    let [observer, retained, promoted] = &sources[..] else {
        unreachable!()
    };
    let original = scene
        .f
        .store
        .try_install_native_established_media(retained, Some(promoted), |_| Ok("incumbent"))
        .unwrap();
    let unaffected = scene
        .f
        .store
        .try_install_native_established_media(observer, Some(retained), |_| {
            Ok("retained-to-observer")
        })
        .unwrap();
    let draft = Move::accepted_after_handoff(&mut scene).await;
    let _writer = draft.db.clone();
    let candidate = draft.origin.clone();
    let store = &scene.f.store;
    assert!(
        install(store, &candidate, observer).is_err(),
        "the outgoing observer was never an authorized publisher"
    );
    let directions = [
        (&candidate, retained),
        (retained, &candidate),
        (observer, &candidate),
    ];
    // The new device owns no public route before its move is committed.
    for (target, source) in directions {
        assert!(install(store, target, source).is_err());
    }
    let answer = draft.commit().await;
    assert_eq!(*original.admit().unwrap(), "incumbent");
    candidate.confirm_runtime_successor(answer).unwrap();
    offers[0].retire();
    assert!(!original.packet_epoch().current());
    let temporary = crate::now() + 10;
    let selected = directions.map(|(target, source)| install(store, target, source).unwrap());
    for route in &selected {
        assert!(*route.admit().unwrap() > temporary);
    }
    assert!(selected.iter().all(|route| route.packet_epoch().current()));

    let reinstalled = install(store, retained, &candidate).unwrap();
    assert!(install(store, &candidate, observer).is_err());

    scene.revoke(&scene.request.credentials[0]);
    assert!(!reinstalled.packet_epoch().current());
    assert!(selected.iter().all(|route| !route.packet_epoch().current()));
    assert_eq!(*unaffected.admit().unwrap(), "retained-to-observer");
}

/// The person's role in the call belongs to them, not to the old device. The
/// new one needs no permission to hand a call over, only what every device
/// needs to take one over.
#[tokio::test]
async fn a_new_device_keeps_the_promoted_role_after_a_handoff_without_the_handoff_permission() {
    for missing in ["", "connection.offer", "stream.subscribe", "membership"] {
        let mut scope = listener();
        scope.operations.push("connection.offer".into());
        scope.operations.retain(|s| s != missing);
        assert!(!scope.operations.iter().any(|s| s == "session.handoff"));
        let HandedOver {
            mut scene,
            sources,
            offers,
        } = HandedOver::new([2, 1, 0], scope).await;
        let _watch = scene.f.store.start_media_authorization_watcher().unwrap();
        let (retained, promoted) = (&sources[1], &sources[2]);
        let person = scene.original.participant.clone();
        let role = |scene: &Scene| {
            let member = scene.roster().members.into_iter();
            let mut member = member.filter(|m| m.member.participant_id == person);
            member.next().unwrap().role
        };
        let before = role(&scene);
        let incumbent = install(&scene.f.store, retained, promoted).unwrap();
        if !missing.is_empty() {
            if missing == "membership" {
                scene.f.remove_member(0);
            }
            let refused = scene.f.store.admit_runtime_peer(
                &scene.request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
                &scene.original,
            );
            assert!(
                matches!(refused, Err(e) if e.code == "forbidden"),
                "{missing}"
            );
            // A refused device leaves the old one exactly as it was. Only the
            // person's own removal ends it.
            let kept = missing != "membership";
            assert_eq!(incumbent.admit().is_ok(), kept, "{missing}");
            assert!(!kept || offers[0].current(), "{missing}");
            continue;
        }
        let draft = Move::accepted_after_handoff(&mut scene).await;
        let _writer = draft.db.clone();
        let candidate = draft.origin.clone();
        let answer = draft.commit().await;
        candidate.confirm_runtime_successor(answer).unwrap();
        offers[0].retire();
        assert_eq!(role(&scene), before);
        let store = &scene.f.store;
        install(store, retained, &candidate)
            .unwrap()
            .admit()
            .unwrap();
        install(store, &candidate, retained)
            .unwrap()
            .admit()
            .unwrap();
        assert!(!incumbent.packet_epoch().current());
    }
}

/// The handoff left this person listening under `session.observation`. A new
/// device needs that permission itself, and its refusal changes nothing.
#[tokio::test]
async fn an_outgoing_observer_moves_only_to_a_device_that_may_observe() {
    for permitted in [false, true] {
        let mut scope = listener();
        assert!(scope.operations.iter().any(|s| s == "session.observation"));
        if !permitted {
            scope.operations.retain(|s| s != "session.observation");
        }
        let HandedOver {
            mut scene,
            sources,
            offers,
        } = HandedOver::new([0, 1, 2], scope).await;
        let _watch = scene.f.store.start_media_authorization_watcher().unwrap();
        let [observer, retained, promoted] = &sources[..] else {
            unreachable!()
        };
        let heard =
            [retained, promoted].map(|source| install(&scene.f.store, observer, source).unwrap());
        if !permitted {
            let store = &scene.f.store;
            let refused = store.admit_runtime_peer(
                &scene.request,
                &crate::AuthorityWait::new(std::time::Duration::from_secs(1)),
                &scene.original,
            );
            assert!(matches!(refused, Err(e) if e.code == "forbidden"));
            assert!(offers[0].current());
            for (route, source) in heard.iter().zip([retained, promoted]) {
                assert!(route.packet_epoch().current());
                route.admit().unwrap();
                install(store, observer, source).unwrap();
                assert!(install(store, source, observer).is_err());
            }
            continue;
        }
        let draft = Move::accepted_after_handoff(&mut scene).await;
        let _writer = draft.db.clone();
        let candidate = draft.origin.clone();
        let store = &scene.f.store;
        let answer = draft.commit().await;
        candidate.confirm_runtime_successor(answer).unwrap();
        offers[0].retire();
        assert!(heard.iter().all(|route| !route.packet_epoch().current()));
        for source in [retained, promoted] {
            install(store, &candidate, source).unwrap();
            assert!(install(store, source, &candidate).is_err());
        }
    }
}

/// The host made this person an observer. No handoff did, so the new device
/// needs only what every listening device needs.
#[tokio::test]
async fn an_ordinary_observer_moves_without_the_handoff_permission() {
    let mut scope = listener();
    scope.operations.retain(|s| s != "session.observation");
    let mut scene = Scene::with_scope(scope);
    scene.role("listen-only", &scene.original.participant, "observer");
    let draft = Move::accepted_after_handoff(&mut scene).await;
    let _writer = draft.db.clone();
    let origin = draft.origin.clone();
    origin
        .confirm_runtime_successor(draft.commit().await)
        .unwrap();
    assert_eq!(origin.runtime_successor_current(), Some(true));
    assert!(origin.capture_publication_direction().is_err());
}

/// Two handoffs later the first agent hears nobody. Moving to another device
/// must not bring back what the first handoff had let them hear.
#[tokio::test]
async fn a_device_move_after_the_next_handoff_does_not_revive_an_old_observer() {
    let (f, offers) = handoff_order::call().await;
    let _watch = f.store.start_media_authorization_watcher().unwrap();
    let people: Vec<_> = offers.iter().map(|o| o.origin().clone()).collect();
    let [first, caller, second, third] = &people[..] else {
        unreachable!()
    };
    f.engage_session();
    let sources = [first, caller, second, third].map(Arc::clone);
    let older = handoff_order::admit(&f, &sources, 0, "older", |_| true);
    let observing = [[first, caller], [first, second]];
    let heard = handoff_order::complete_with(&f, &sources, &older, None, 1, &observing);
    let sources = [second, caller, third, first].map(Arc::clone);
    let newer = handoff_order::admit(&f, &sources, 2, "newer", |_| true);
    handoff_order::complete(&f, &sources, &newer, Some(first), 2);

    let target = (
        key(&f),
        endpoint(&f, vec!["audio".into()], "replacement"),
        "device-after-two-handoffs".into(),
    );
    let mut scene = Scene::from_parts(f, first.clone(), caller.clone(), listener(), target, 1);
    let draft = Move::accepted_after_handoff(&mut scene).await;
    let _writer = draft.db.clone();
    let candidate = draft.origin.clone();
    let answer = draft.commit().await;
    candidate.confirm_runtime_successor(answer).unwrap();
    offers[0].retire();
    let store = &scene.f.store;
    for other in [caller, second, third] {
        let id = other.connection_id();
        assert!(
            !handoff_order::hears(store, &candidate, other),
            "hears {id}"
        );
        assert!(
            !handoff_order::hears(store, other, &candidate),
            "{id} hears"
        );
    }
    assert!(
        handoff_order::hears(store, caller, third),
        "the call goes on"
    );
    assert!(heard.iter().all(|route| route.admit().is_err()));
}
