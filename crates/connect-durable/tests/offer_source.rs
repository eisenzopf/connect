//! Offers and moves share a single operation ID namespace and row layout.
mod common;
#[path = "offer_source/expiry.rs"]
mod expiry;
use common::*;
use connect_durable::*;
use rusqlite::Connection;

fn source(epoch: u64) -> OperationSource {
    OperationSource {
        conversation_id: "room".into(),
        session_id: "session".into(),
        connection_id: Some("native".into()),
        expected_revision: Some(0),
        authority: Some(OperationAuthority::Offer(OfferAuthority {
            actor_participant_id: "member".into(),
            actor_epoch: epoch,
            initiator_identity: "initiator".into(),
        })),
    }
}

fn original(fx: Fixture) -> AcceptIntent<'static> {
    AcceptIntent {
        command: Command::ConnectionOffer,
        journal: Some(37),
        ..intent(fx, b"one-offer")
    }
}

#[tokio::test]
async fn subscribe_and_unsubscribe_may_not_exchange_authority() {
    let path = db("subscription-scope");
    let d = open(&path);
    let fx = fixture(&d).await;
    for (command, operation_id) in [
        (Command::ConnectionUpdate, b"update".as_slice()),
        (Command::CapabilityAdvertise, b"advertise".as_slice()),
        (Command::StreamSubscribe, b"subscribe".as_slice()),
        (Command::StreamUnsubscribe, b"unsubscribe".as_slice()),
    ] {
        let request = AcceptIntent {
            command,
            operation_id,
            terminal_reserve: None,
            ..original(fx)
        };
        for (tag, authority) in [
            (
                Command::ConnectionUpdate,
                OperationAuthority::Update(source(5).offer().unwrap().clone()),
            ),
            (
                Command::StreamSubscribe,
                OperationAuthority::Subscribe(source(5).offer().unwrap().clone()),
            ),
            (
                Command::StreamUnsubscribe,
                OperationAuthority::Unsubscribe(source(5).offer().unwrap().clone()),
            ),
            (
                Command::CapabilityAdvertise,
                OperationAuthority::Advertise(source(5).offer().unwrap().clone()),
            ),
            (
                Command::ConnectionEnd,
                OperationAuthority::End(source(5).offer().unwrap().clone()),
            ),
        ] {
            let scope = OperationSource {
                authority: Some(authority),
                ..source(5)
            };
            let result = d
                .write(move |tx| tx.accept_with_source(request, Some(&scope)))
                .await;
            if tag != command {
                assert!(matches!(result, Err(Error::Invalid(_))));
                continue;
            }
            let created = result.unwrap();
            assert_eq!(created.cost.data_statements(), 1);
            let key = accepted(created.value).op();
            let row = d
                .read(move |r| r.operation_by_key(key))
                .await
                .unwrap()
                .value
                .unwrap();
            let saved = row.source.unwrap();
            assert!(
                saved.offer().is_none() && saved.end().is_none() && saved.replacement().is_none()
            );
            for action in [
                Command::ConnectionUpdate,
                Command::StreamSubscribe,
                Command::StreamUnsubscribe,
                Command::CapabilityAdvertise,
            ] {
                assert_eq!(saved.control(action).is_some(), action == command);
            }
        }
    }
    d.close();
}

#[tokio::test]
async fn end_receipt_is_not_an_offer_grant_and_restarts_without_its_parent() {
    let path = db("end-source");
    let d = open(&path);
    let fx = fixture(&d).await;
    let end = AcceptIntent {
        command: Command::ConnectionEnd,
        terminal_reserve: None,
        ..original(fx)
    };
    let scope = || {
        let mut s = source(9);
        s.authority = Some(OperationAuthority::End(s.offer().unwrap().clone()));
        s
    };
    for (request, invalid) in [
        (original(fx), scope()),
        (end, source(9)),
        (
            end,
            OperationSource {
                connection_id: None,
                ..scope()
            },
        ),
        (
            end,
            OperationSource {
                authority: None,
                ..scope()
            },
        ),
    ] {
        assert!(matches!(
            d.write(move |tx| tx.accept_with_source(request, Some(&invalid)))
                .await,
            Err(Error::Invalid(_))
        ));
    }
    let created = d
        .write(move |tx| tx.accept_with_source(end, Some(&scope())).map(accepted))
        .await
        .unwrap();
    assert_eq!(created.cost.data_statements(), 1);
    let handle = created.value;
    let key = handle.op();
    let finished = d
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
        .await
        .unwrap();
    assert_eq!(finished.cost.data_statements(), 1);
    d.close();
    let reopened = open(&path);
    let found = reopened
        .read(move |r| r.operation_by_key(key))
        .await
        .unwrap();
    assert_eq!(found.cost.data_statements(), 1);
    let row = found.value.unwrap();
    assert_eq!(row, finished.value);
    let saved = row.source.as_ref().unwrap();
    assert_eq!(saved.as_ref(), &scope());
    assert!(saved.offer().is_none() && saved.replacement().is_none());
    assert_eq!(saved.end().unwrap().actor_epoch, 9);
    assert!(matches!(
        reopened
            .write(move |tx| tx.accept_with_source(original(fx), Some(&source(9))))
            .await,
        Err(Error::Conflict(_))
    ));
    let again = reopened
        .write(move |tx| tx.accept_with_source(end, Some(&scope())))
        .await
        .unwrap();
    assert!(matches!(again.value, Accept::Replay(r) if r == row));
    reopened.close();
}

#[tokio::test]
async fn offer_carries_its_original_epoch_and_has_no_replacement_fields_after_restart() {
    let path = db("offer-source");
    let d = open(&path);
    let fx = fixture(&d).await;
    let created = d
        .write(move |tx| {
            tx.accept_with_source(original(fx), Some(&source(9)))
                .map(accepted)
        })
        .await
        .unwrap();
    assert_eq!(created.cost.data_statements(), 1);
    let handle = created.value;
    let key = handle.op();
    let finished = d
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
        .await
        .unwrap();
    assert_eq!(finished.cost.data_statements(), 1);
    d.close();
    let reopened = open(&path);
    let found = reopened
        .read(move |r| r.operation_by_key(key))
        .await
        .unwrap();
    assert_eq!(found.cost.data_statements(), 1);
    assert_eq!(found.value.as_ref(), Some(&finished.value));
    let stored = found.value.unwrap().source.unwrap();
    assert_eq!(stored.as_ref(), &source(9));
    assert!(stored.replacement().is_none());
    assert_eq!(stored.offer().unwrap().actor_epoch, 9);
    let again = reopened
        .write(move |tx| tx.accept_with_source(original(fx), Some(&source(9))))
        .await
        .unwrap();
    assert!(matches!(again.value,Accept::Replay(r) if r==finished.value));
    let changed = reopened
        .write(move |tx| tx.accept_with_source(original(fx), Some(&source(10))))
        .await;
    assert!(matches!(changed, Err(Error::Conflict(_))));
    reopened.close();
}

#[tokio::test]
async fn partial_or_mistyped_offer_subjects_are_never_an_authorization() {
    let path = db("offer-partial");
    let d = open(&path);
    let fx = fixture(&d).await;
    for invalid in [
        source(0),
        OperationSource {
            authority: None,
            ..source(1)
        },
        OperationSource {
            connection_id: None,
            ..source(1)
        },
    ] {
        assert!(matches!(
            d.write(move |tx| tx.accept_with_source(original(fx), Some(&invalid)))
                .await,
            Err(Error::Invalid(_))
        ));
    }
    assert!(matches!(
        d.write(move |tx| tx.accept_with_source(intent(fx, b"move"), Some(&source(1))))
            .await,
        Err(Error::Invalid(_))
    ));
    let handle = d
        .write(move |tx| {
            tx.accept_with_source(original(fx), Some(&source(3)))
                .map(accepted)
        })
        .await
        .unwrap()
        .value;
    let key = handle.op();
    let sql = Connection::open(&path).unwrap();
    for (damage, restore) in [
        ("command=2", "command=1"),
        ("replacement_transport=2", "replacement_transport=NULL"),
        ("retained_identity='other'", "retained_identity=NULL"),
        (
            "candidate_connection_id='target'",
            "candidate_connection_id=NULL",
        ),
        ("actor_epoch=0", "actor_epoch=3"),
        ("connection_id=NULL", "connection_id='native'"),
        (
            "actor_participant_id=NULL,actor_epoch=NULL,initiator_identity=NULL",
            "actor_participant_id='member',actor_epoch=3,initiator_identity='initiator'",
        ),
    ] {
        let update = |fields: &str| {
            assert_eq!(
                sql.execute(
                    &format!("UPDATE durable_operations SET {fields} WHERE op_k=?1"),
                    [key.get()]
                )
                .unwrap(),
                1
            )
        };
        update(damage);
        assert!(
            matches!(
                d.read(move |r| r.operation_by_key(key)).await,
                Err(Error::Storage)
            ),
            "accepted {damage}"
        );
        assert!(
            matches!(
                d.read(|r| r.unfinished_operations()).await,
                Err(Error::Storage)
            ),
            "startup accepted {damage}"
        );
        update(restore);
        assert_eq!(
            d.read(move |r| r.operation_by_key(key))
                .await
                .unwrap()
                .value
                .unwrap()
                .source
                .as_deref(),
            Some(&source(3))
        );
    }
    d.close();
}

fn signal() -> EffectIntent<'static> {
    EffectIntent {
        provider: Provider::DeviceSignal,
        provider_ref: None,
    }
}

#[tokio::test]
async fn only_the_original_committed_device_signal_can_dispatch_once() {
    let d = open(&db("device-dispatch"));
    let fx = fixture(&d).await;
    let other = open(&db("device-other"));
    let begin = d
        .write(move |tx| {
            let input = AcceptIntent {
                expires_at: Some(i64::MAX),
                ..original(fx)
            };
            let h = accepted(tx.accept_with_source(input, Some(&source(9)))?);
            tx.begin_effect_kept(&h, signal())
        })
        .await
        .unwrap();
    let (h, key) = begin.value;
    assert_eq!(begin.cost.data_statements(), 3);
    assert!(other.claim_offer(&h, key).is_err());
    let claim = d.claim_offer(&h, key).unwrap();
    assert!(claim.issued_by(&d));
    assert!(!claim.issued_by(&other));
    assert_eq!(claim.operation_id(), b"one-offer");
    assert_eq!(claim.source(), &source(9));
    assert_eq!(claim.journal(), 37);
    assert_eq!(claim.owner(), fx.owner);
    assert_eq!(claim.expires_at(), i64::MAX);
    assert_eq!(claim.record_id(), d.ids().encode(h.op()));
    assert!(d.claim_offer(&h, key).is_err());
}

#[tokio::test]
async fn uncommitted_signal_cannot_escape_even_when_the_same_key_and_name_are_reused() {
    let d = open(&db("device-rollback"));
    let fx = fixture(&d).await;
    let (send, recv) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    let d = std::sync::Arc::new(d);
    let worker = d.clone();
    let job = tokio::spawn(async move {
        worker
            .write(move |tx| {
                let input = AcceptIntent {
                    expires_at: Some(i64::MAX),
                    ..original(fx)
                };
                let h = accepted(tx.accept_with_source(input, Some(&source(9)))?);
                send.send(tx.begin_effect_kept(&h, signal())?).unwrap();
                wait.recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
                tx.fault_abort_transaction();
                Ok(())
            })
            .await
    });
    let (leaked, key) = recv.await.unwrap();
    assert!(d.claim_offer(&leaked, key).is_err());
    release.send(()).unwrap();
    assert!(job.await.unwrap().is_err());
    let replacement = d
        .write(move |tx| {
            let input = AcceptIntent {
                expires_at: Some(i64::MAX),
                ..original(fx)
            };
            let h = accepted(tx.accept_with_source(input, Some(&source(9)))?);
            tx.begin_effect_kept(&h, signal())
        })
        .await
        .unwrap();
    assert_eq!(leaked.op(), replacement.value.0.op());
    assert_eq!(key, replacement.value.1);
    assert!(d.claim_offer(&leaked, key).is_err());
    assert!(d
        .write(move |tx| tx.finish(leaked, Outcome::Succeeded(None)))
        .await
        .is_err());
    assert!(d.claim_offer(&replacement.value.0, key).is_ok());
}

#[tokio::test]
async fn terminal_commit_withdraws_dispatch_even_if_the_service_keeps_the_begun_handle() {
    let d = open(&db("device-closed"));
    let fx = fixture(&d).await;
    let (h, key) = d
        .write(move |tx| {
            let input = AcceptIntent {
                expires_at: Some(i64::MAX),
                ..original(fx)
            };
            let h = accepted(tx.accept_with_source(input, Some(&source(9)))?);
            tx.begin_effect_kept(&h, signal())
        })
        .await
        .unwrap()
        .value;
    let h = std::sync::Arc::new(h);
    let kept = h.clone();
    d.write(move |tx| {
        tx.settle_effect(key, Settlement::Failed, None)?;
        tx.finish_kept(&kept, Outcome::Cancelled(None))
    })
    .await
    .unwrap();
    assert!(d.claim_offer(&h, key).is_err());
}

async fn active_offer(d: &Durable, fx: Fixture) -> (Accepted, EffectKey) {
    d.write(move |tx| {
        let input = AcceptIntent {
            expires_at: Some(i64::MAX),
            ..original(fx)
        };
        let h = accepted(tx.accept_with_source(input, Some(&source(9)))?);
        tx.begin_effect_kept(&h, signal())
    })
    .await
    .unwrap()
    .value
}

#[tokio::test]
async fn committed_signal_cannot_first_dispatch_after_operation_cancelled() {
    let d = open(&db("late-cancel"));
    let (h, key) = active_offer(&d, fixture(&d).await).await;
    let stale = d
        .write(move |tx| {
            tx.finish_kept(&h, Outcome::Cancelled(None))?;
            Ok(h)
        })
        .await
        .unwrap()
        .value;
    assert!(
        d.claim_offer(&stale, key).is_err(),
        "late signal after CANCELLED"
    );
}

#[tokio::test]
async fn committed_signal_cannot_first_dispatch_after_failed_effect() {
    let d = open(&db("late-settle"));
    let (h, key) = active_offer(&d, fixture(&d).await).await;
    d.write(move |tx| tx.settle_effect(key, Settlement::Failed, None))
        .await
        .unwrap();
    assert!(d.claim_offer(&h, key).is_err(), "late signal after FAILED");
}

#[tokio::test]
async fn committed_signal_cannot_first_dispatch_after_close_unknown() {
    let d = open(&db("late-unknown"));
    let (h, key) = active_offer(&d, fixture(&d).await).await;
    let op = h.op();
    let revision = h.revision();
    d.write(move |tx| tx.close_operation(op, OperationState::Committing, revision, Close::Unknown))
        .await
        .unwrap();
    assert!(d.claim_offer(&h, key).is_err(), "late signal after UNKNOWN");
}

#[tokio::test]
async fn failed_settlement_retains_exact_right_but_committed_unknown_withdraws_it() {
    let d = open(&db("unknown-settlement"));
    let (h, key) = active_offer(&d, fixture(&d).await).await;
    assert!(d
        .write(move |tx| {
            tx.settle_effect(key, Settlement::Failed, None)?;
            tx.fault_abort_transaction();
            Ok(())
        })
        .await
        .is_err());
    let claim = d.claim_offer(&h, key).unwrap();
    assert!(claim.open());
    d.write(move |tx| tx.lose_effect_outcome(key))
        .await
        .unwrap();
    assert!(!claim.open());
}
