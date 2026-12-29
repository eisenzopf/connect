//! Terminal commands and process shutdown fence general owner turns.
//! Only the matching offer ticket can complete a late physical release.
use super::*;
mod end_dispatch;
mod settlement;
use connect_session_runtime::{connection::*, Negotiation};

fn admit(owner: &SessionRuntime, slot: SlotRef, ready: bool) -> Negotiation {
    admit_with_stop(owner, slot, ready, CancellationToken::new())
}

fn admit_with_stop(
    owner: &SessionRuntime,
    slot: SlotRef,
    ready: bool,
    stop: CancellationToken,
) -> Negotiation {
    let request = OfferRequest {
        original: o("original"),
        connection: c("public"),
        digest: "digest".into(),
        deadline: owner.now() + 60_000,
    };
    let spec = PrepareSpec {
        connection: request.connection.clone(),
        participant: p("alice"),
        membership_epoch: 1,
        endpoint: EndpointId::new("endpoint").unwrap(),
        runtime_connection: RuntimeConnectionId::new("laptop").unwrap(),
        generation: 1,
        replaces: None,
        offer_original: request.original.clone(),
        offer: Offer {
            streams: vec![OfferedStream {
                id: TrackId::new("audio").unwrap(),
                medium: Medium::Audio,
                direction: StreamDirection::SendRecv,
                codecs: vec!["opus".into()],
            }],
        },
        recipients: [p("alice"), p("bob")].into(),
    };
    owner
        .accept_transport(slot, stop, |session| {
            let generation = session.attachment(&c("laptop")).unwrap().generation;
            let ticket = session
                .accepted_offer(
                    spec,
                    request,
                    generation,
                    Arc::new(|revision| OfferAuthority {
                        current: true,
                        binding: true,
                        expected_revision: Some(revision),
                        capacity: true,
                    }),
                )
                .unwrap();
            if ready {
                let streams = vec![NegotiatedStream {
                    id: TrackId::new("audio").unwrap(),
                    medium: Medium::Audio,
                    direction: StreamDirection::SendRecv,
                    codec: "opus".into(),
                    local_id: 1,
                    stream_generation: 1,
                    connection_generation: 1,
                }];
                session
                    .answer_offer(
                        &ticket,
                        Answer {
                            streams: streams.clone(),
                        },
                    )
                    .unwrap();
                session
                    .ready_offer(
                        &ticket,
                        ReadyReport {
                            streams,
                            stream_revision: 1,
                            participant_revision: 1,
                        },
                    )
                    .unwrap();
            }
            Ok(ticket)
        })
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn teardown_waits_for_its_exact_offer_and_cannot_confirm_via_forced_close() {
    for forced in [false, true] {
        let stop = CancellationToken::new();
        let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
        let slot = two_party(&owner);
        conversation(&owner, slot);
        let offer = admit(&owner, slot, true);
        let next = two_party_in(&owner, "sibling");
        conversation(&owner, next);
        assert!(owner.fence_and_join(slot, "another").is_err());
        assert_eq!(owner.read(slot, |s| s.edges().count()).unwrap(), 2);
        let release = owner.fence_and_join(slot, "room").unwrap();
        assert_eq!(owner.read(slot, |s| s.edges().count()).unwrap(), 0);
        assert!(owner.fence_and_join(slot, "room").is_err());
        let mut completion = std::pin::pin!(release.joined());
        use std::{
            future::Future,
            task::{Context, Waker},
        };
        let mut cx = Context::from_waker(Waker::noop());
        assert!(completion.as_mut().poll(&mut cx).is_pending());
        // A different slot's notification must not be a release proof.
        owner
            .fence_and_join(next, "room")
            .unwrap()
            .joined()
            .await
            .unwrap();
        assert!(completion.as_mut().poll(&mut cx).is_pending());
        if forced {
            owner.close(slot).unwrap();
            assert_eq!(completion.await, Err(RuntimeError::Stale));
        } else {
            assert!(matches!(
                owner.release_offer(slot, &offer),
                Ok(Observed::Applied(_))
            ));
            completion.await.unwrap();
        }
        let reused = two_party(&owner);
        conversation(&owner, reused);
        assert_ne!(reused, slot);
        assert!(owner.fence_and_join(slot, "room").is_err());
        assert_eq!(owner.read(reused, |s| s.edges().count()).unwrap(), 2);
        stop.cancel();
    }
}

#[tokio::test]
async fn stop_fences_general_turns_but_the_exact_final_offer_releases_the_slot() {
    for ready in [true, false] {
        let stop = CancellationToken::new();
        let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.child_token());
        let old = two_party(&owner);
        conversation(&owner, old);
        let first = admit(&owner, old, ready);
        assert!(owner.terminal(&key("s1"), "room").unwrap());
        assert_eq!(owner.resolve(&key("s1")).unwrap(), old);
        assert!(matches!(
            owner.release_offer(old, &first),
            Ok(Observed::Applied(_))
        ));
        assert_eq!(owner.runtime.stats().resident, 0);

        // Reuse the public, operation and physical IDs. Neither the stale
        // directory handle nor its ticket can finish the new incarnation.
        let next = two_party(&owner);
        conversation(&owner, next);
        let second = admit(&owner, next, ready);
        assert_ne!(old, next);
        assert!(owner.terminal(&key("s1"), "room").unwrap());
        stop.cancel();
        assert_eq!(
            owner.turn(next, |s| (s.release_offer(&second), Vec::new())),
            Err(RuntimeError::Stale)
        );
        assert_eq!(owner.release_offer(old, &first), Err(RuntimeError::Stale));
        assert_eq!(owner.release_offer(next, &first), Ok(Observed::Stale));
        assert_eq!(owner.runtime.stats().resident, 1);
        let Observed::Applied(effects) = owner.release_offer(next, &second).unwrap() else {
            panic!()
        };
        if ready {
            assert!(matches!(
                effects.as_slice(),
                [ConnectionEffect::Durable(Durable::Retired {
                    fact: ConnectionFact {
                        generation: 2,
                        revision: 3,
                        stream_revision: None,
                        ..
                    },
                    ..
                })]
            ));
        } else {
            assert!(matches!(
                effects.as_slice(),
                [ConnectionEffect::Durable(Durable::Finished {
                    fact: ConnectionFact {
                        generation: 2,
                        revision: 2,
                        ..
                    },
                    ..
                })]
            ));
        }
        assert_eq!(owner.runtime.stats().resident, 0);
        assert_eq!(owner.release_offer(next, &second), Err(RuntimeError::Stale));
        assert!(
            owner
                .shutdown_until(tokio::time::Instant::now() + Duration::from_secs(1))
                .await
        );
    }
}

#[tokio::test]
async fn a_terminal_fence_wakes_only_its_slot_and_only_after_publication() {
    for ready in [false, true] {
        let root = CancellationToken::new();
        let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), root.clone());
        let live = two_party(&owner);
        conversation(&owner, live);
        let other = two_party_in(&owner, "another");
        conversation(&owner, other);
        let original = root.child_token();
        let sibling = root.child_token();
        let ticket = admit_with_stop(&owner, live, ready, original.clone());
        let sibling_ticket = admit_with_stop(&owner, other, ready, sibling.clone());
        let release = owner.fence_and_join(live, "room").unwrap();
        assert!(!original.is_cancelled());
        assert_eq!(owner.read(live, |s| s.edges().count()).unwrap(), 0);
        assert_eq!(
            owner.release_offer(live, &sibling_ticket).unwrap(),
            Observed::Stale
        );
        let wait = async {
            original.cancelled().await;
            assert!(!sibling.is_cancelled());
            assert_eq!(owner.read(other, |s| s.edges().count()).unwrap(), 2);
            owner.release_offer(live, &ticket).unwrap();
        };
        let (done, ()) = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::join!(release.joined(), wait)
        })
        .await
        .unwrap();
        done.unwrap();
        owner.release_offer(other, &sibling_ticket).unwrap();
        owner
            .fence_and_join(other, "room")
            .unwrap()
            .joined()
            .await
            .unwrap();
        assert!(!sibling.is_cancelled());
        root.cancel();
    }
}

#[tokio::test]
async fn remote_offer_fence_moves_only_the_original_physical_disconnect_generation() {
    let stop = CancellationToken::new();
    let owner = SessionRuntime::start(1, 64, Arc::new(Fake::default()), stop.clone());
    let registration = std::sync::OnceLock::new();
    let (slot, generation) = owner
        .project_bound_attachment(
            Attachment {
                key: key("room-session"),
                connection: c("laptop"),
                participant: p("alice"),
                membership_epoch: 1,
                conversation: "room",
                public: "public",
                identity: "alice",
                topology_revision: 1,
                role: "speaker",
            },
            Some(&registration),
        )
        .unwrap();
    let bound = registration.get().unwrap();
    let offer = admit(&owner, slot, true);
    let stale = NativeAttachment::new(slot, generation);
    assert_eq!(
        owner.remote_offer_ended(&stale, &offer),
        Err(RuntimeError::Stale)
    );
    assert_eq!(bound.snapshot(), (slot, generation));
    owner.remote_offer_ended(bound, &offer).unwrap();
    assert_ne!(bound.snapshot().1, generation);
    assert_eq!(
        owner.disconnect_native(&c("laptop"), &stale),
        Err(RuntimeError::Stale)
    );
    assert!(owner.attached("laptop").is_some());
    owner.disconnect_native(&c("laptop"), bound).unwrap();
    assert!(owner.attached("laptop").is_none());
    assert!(matches!(
        owner.release_offer(slot, &offer),
        Ok(Observed::Applied(_))
    ));
    stop.cancel();
}
