//! A whole Session is never the guest's similarly named Connection.
//! Success must be bound to a committed effect and one writer.
#[path = "session_end/capacity.rs"]
mod capacity;
mod common;
#[path = "session_end/transition.rs"]
mod transition;
use common::*;
use connect_durable::*;
use std::sync::Arc;

fn actor() -> OfferAuthority {
    OfferAuthority {
        actor_participant_id: "by".into(),
        actor_epoch: 3,
        initiator_identity: "guest".into(),
    }
}

fn source() -> OperationSource {
    OperationSource {
        conversation_id: "conversation".into(),
        session_id: "session".into(),
        connection_id: None,
        expected_revision: Some(0),
        authority: Some(OperationAuthority::SessionEnd(actor())),
    }
}

fn request(fx: Fixture) -> AcceptIntent<'static> {
    AcceptIntent {
        command: Command::SessionEnd,
        terminal_reserve: None,
        expires_at: Some(i64::MAX),
        journal: Some(17),
        ..intent(fx, b"clear")
    }
}

fn device() -> EffectIntent<'static> {
    EffectIntent {
        provider: Provider::DeviceSignal,
        provider_ref: None,
    }
}

async fn begin(d: &Durable, fx: Fixture) -> (Arc<Accepted>, EffectKey) {
    let done = d
        .write(move |tx| {
            let original = accepted(tx.accept_with_source(request(fx), Some(&source()))?);
            let issued = tx.begin_effect_kept(&original, device())?;
            assert!(!issued.0.session_end_committed());
            Ok(issued)
        })
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 3);
    assert!(done.value.0.session_end_committed());
    (Arc::new(done.value.0), done.value.1)
}

#[tokio::test]
async fn a_rolled_back_end_ticket_does_not_revive_on_a_later_commit_of_the_same_id() {
    let d = open(&db("session-end-ticket"));
    let fx = fixture(&d).await;
    let (sent, lost) = tokio::sync::oneshot::channel();
    let refused = d
        .write_retained(move |tx| {
            let original = accepted(tx.accept_with_source(request(fx), Some(&source()))?);
            let signal = tx.begin_effect_kept(&original, device())?;
            assert!(!signal.0.session_end_committed());
            assert!(sent.send(signal).is_ok());
            Err::<(), _>(Error::Conflict("refuse end"))
        })
        .await;
    assert!(matches!(refused, Err(Error::Conflict("refuse end"))));
    let (first, effect) = lost.await.unwrap();
    assert!(!first.session_end_committed());
    let (retry, current) = begin(&d, fx).await;
    assert!(!first.session_end_committed());
    assert!(d.control_signal(&first, effect).is_err());
    assert!(d
        .control_signal(&retry, current)
        .unwrap()
        .permits_session_end(&retry));
    d.close();
}

#[tokio::test]
async fn session_end_cannot_borrow_a_connection_or_an_unbound_revision() {
    let d = open(&db("session-end-control"));
    let fx = fixture(&d).await;
    for n in 0..12 {
        let mut req = request(fx);
        let mut s = source();
        match n {
            0 => s.authority = Some(OperationAuthority::End(actor())),
            1 => s.connection_id = Some("session".into()),
            2 => s.authority = None,
            3 => req.command = Command::ConnectionEnd,
            4 => s.expected_revision = None,
            5 => s.expected_revision = Some(9_007_199_254_740_992),
            6 => req.journal = None,
            7 => req.expires_at = None,
            8 => req.terminal_reserve = Some(1),
            9 => {
                s.authority = Some(OperationAuthority::SessionEnd(OfferAuthority {
                    actor_epoch: 0,
                    ..actor()
                }))
            }
            10 => req.command = Command::SessionCancel,
            _ => {}
        }
        let result = d
            .write(move |tx| tx.accept_with_source(req, (n != 11).then_some(&s)))
            .await;
        assert!(matches!(result, Err(Error::Invalid(_))), "case {n}");
    }
    let (handle, effect) = begin(&d, fx).await;
    let original = &handle.control().unwrap().source;
    assert_eq!(original.session_end(), Some(&actor()));
    assert!(original.end().is_none() && original.control(Command::SessionEnd).is_none());
    assert!(d.claim_offer(&handle, effect).is_err());
    assert!(d.control_signal(&handle, effect).is_ok());
}

#[tokio::test]
async fn exact_join_survives_rollback_and_restart_without_reissuing_a_dispatch() {
    let file = db("session-end-replay");
    let d = open(&file);
    let fx = fixture(&d).await;
    let (handle, effect) = begin(&d, fx).await;
    let original = d.control_signal(&handle, effect).unwrap();
    assert!(d.control_signal(&handle, effect).is_err());
    for skip in [0, 1, 2] {
        let keep = handle.clone();
        let result = d
            .write(move |tx| {
                if skip != 0 {
                    tx.settle_effect(
                        effect,
                        if skip == 1 {
                            Settlement::Failed
                        } else {
                            Settlement::Confirmed
                        },
                        None,
                    )?;
                }
                let row = tx.finish_kept(&keep, Outcome::Succeeded(Some(b"joined")))?;
                if skip != 2 {
                    tx.control_publication(&keep, &row)?;
                }
                Ok(row)
            })
            .await;
        assert!(matches!(result, Err(Error::Conflict(_))), "case {skip}");
    }
    let (row, mut proof) = d
        .write(move |tx| {
            tx.settle_effect(effect, Settlement::Confirmed, None)?;
            let row = tx.finish_kept(&handle, Outcome::Succeeded(Some(b"joined")))?;
            let proof = tx.control_publication(&handle, &row)?;
            Ok((row, proof))
        })
        .await
        .unwrap()
        .value;
    proof.consume(&original, &row).unwrap();
    assert!(proof.consume(&original, &row).is_err());
    d.close();
    let d = open(&file);
    let mut other_session = request(fx);
    other_session.session = Some(fx.new_session_key());
    for (req, s) in [
        (other_session, source()),
        (
            request(fx),
            OperationSource {
                expected_revision: Some(1),
                ..source()
            },
        ),
        (
            request(fx),
            OperationSource {
                authority: Some(OperationAuthority::SessionEnd(OfferAuthority {
                    actor_epoch: 4,
                    ..actor()
                })),
                ..source()
            },
        ),
    ] {
        let r = d
            .write(move |tx| tx.accept_with_source(req, Some(&s)))
            .await;
        assert!(matches!(r, Err(Error::Conflict(_))));
    }
    let replay = d
        .write(move |tx| tx.accept_with_source(request(fx), Some(&source())))
        .await
        .unwrap();
    assert!(matches!(replay.value, Accept::Replay(saved) if saved==row));
    assert_eq!(replay.cost.data_statements(), 2);
}

#[tokio::test]
async fn a_crash_after_begin_leaves_a_single_unknown_original() {
    let file = db("session-end-unknown");
    let d = open(&file);
    let fx = fixture(&d).await;
    let (handle, effect) = begin(&d, fx).await;
    let op = handle.op();
    let revision = handle.revision();
    let epoch = d
        .read(move |r| r.operation_by_key(op))
        .await
        .unwrap()
        .value
        .unwrap()
        .owner_epoch;
    d.close();
    let d = open(&file);
    assert!(d.control_signal(&handle, effect).is_err());
    let unknown = d
        .write(move |tx| {
            tx.close_effect_unknown(effect, epoch)?;
            tx.close_operation(op, OperationState::Committing, revision, Close::Unknown)
        })
        .await
        .unwrap()
        .value;
    assert_eq!(unknown.state, OperationState::Unknown);
    assert_eq!(unknown.source.as_deref(), Some(&source()));
    let version = unknown.revision;
    let unconfirmed = d
        .write(move |tx| {
            // Ignoring an error inside the write must not commit the UPDATE.
            let _ = tx.reconcile_operation(op, version, Outcome::Succeeded(Some(b"unconfirmed")));
            Ok(())
        })
        .await;
    assert!(matches!(unconfirmed, Err(Error::Conflict(_))));
    let retry = d
        .write(move |tx| tx.accept_with_source(request(fx), Some(&source())))
        .await
        .unwrap();
    assert!(matches!(retry.value,Accept::Replay(saved) if saved==unknown));
}

#[tokio::test]
async fn an_unclaimed_dispatch_dies_with_its_terminal_operation() {
    let d = open(&db("session-end-close"));
    let (handle, effect) = begin(&d, fixture(&d).await).await;
    let (op, rev) = (handle.op(), handle.revision());
    d.write(move |tx| tx.close_operation(op, OperationState::Committing, rev, Close::Unknown))
        .await
        .unwrap();
    assert!(d.control_signal(&handle, effect).is_err());
}

#[tokio::test]
async fn a_transition_session_without_an_integer_session_key_is_still_scoped() {
    let d = open(&db("session-end-transition"));
    let fx = fixture(&d).await;
    let input = AcceptIntent {
        session: None,
        ..request(fx)
    };
    let (handle, effect) = d
        .write(move |tx| {
            let original = accepted(tx.accept_with_source(input, Some(&source()))?);
            tx.begin_effect_kept(&original, device())
        })
        .await
        .unwrap()
        .value;
    let signal = d.control_signal(&handle, effect).unwrap();
    let (row, mut publication) = d
        .write(move |tx| {
            tx.settle_effect(effect, Settlement::Confirmed, None)?;
            let row = tx.finish_kept(&handle, Outcome::Succeeded(Some(b"joined")))?;
            let publication = tx.control_publication(&handle, &row)?;
            Ok((row, publication))
        })
        .await
        .unwrap()
        .value;
    publication.consume(&signal, &row).unwrap();
    assert_eq!(row.source.as_deref(), Some(&source()));
    assert!(row.session.is_none());
    let changed = d
        .write(move |tx| tx.accept_with_source(request(fx), Some(&source())))
        .await;
    assert!(matches!(changed, Err(Error::Conflict(_))));
}

#[tokio::test]
async fn a_single_job_cannot_issue_a_finished_dispatch_and_rollback_does_not_close_it() {
    let d = open(&db("session-end-same-job"));
    let fx = fixture(&d).await;
    let (handle, effect) = d
        .write(move |tx| {
            let original = accepted(tx.accept_with_source(request(fx), Some(&source()))?);
            let (handle, effect) = tx.begin_effect_kept(&original, device())?;
            tx.finish_kept(&handle, Outcome::Cancelled(None))?;
            Ok((handle, effect))
        })
        .await
        .unwrap()
        .value;
    assert!(d.control_signal(&handle, effect).is_err());

    let d = open(&db("session-end-rollback"));
    let (h, effect) = begin(&d, fixture(&d).await).await;
    let copy = h.clone();
    let failure = d
        .write(move |tx| {
            tx.finish_kept(&copy, Outcome::Cancelled(None))?;
            Err::<(), _>(Error::Storage)
        })
        .await;
    assert!(matches!(failure, Err(Error::Storage)));
    assert!(d.control_signal(&h, effect).is_ok());
}
