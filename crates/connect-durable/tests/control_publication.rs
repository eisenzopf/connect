//! The control writer may issue only one attempt. Neither numeric key
//! reuse, terminal reads nor an uncommitted response can activate it.
mod common;
use common::*;
use connect_durable::*;
use std::sync::Arc;

fn device() -> EffectIntent<'static> {
    EffectIntent {
        provider: Provider::DeviceSignal,
        provider_ref: None,
    }
}

async fn begin(d: &Durable, fx: Fixture, id: &'static [u8]) -> (Arc<Accepted>, EffectKey) {
    let done = d
        .write(move |tx| {
            let source = OperationSource {
                conversation_id: "room".into(),
                session_id: "current".into(),
                connection_id: Some("active".into()),
                expected_revision: Some(7),
                authority: Some(OperationAuthority::Update(OfferAuthority {
                    actor_participant_id: "member".into(),
                    actor_epoch: 3,
                    initiator_identity: "guest".into(),
                })),
            };
            let request = AcceptIntent {
                command: Command::ConnectionUpdate,
                terminal_reserve: None,
                expires_at: Some(i64::MAX),
                journal: Some(4),
                ..intent(fx, id)
            };
            let original = accepted(tx.accept_with_source(request, Some(&source))?);
            tx.begin_effect_kept(&original, device())
        })
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 3);
    (Arc::new(done.value.0), done.value.1)
}

#[tokio::test]
async fn confirmed_controls_require_one_committed_job_and_the_original_begun_handle() {
    let d = open(&db("control"));
    let foreign = open(&db("other"));
    let fx = fixture(&d).await;
    let (handle, effect) = begin(&d, fx, b"op").await;
    let (elsewhere, other) = begin(&foreign, fixture(&foreign).await, b"op").await;
    assert_eq!(handle.op(), elsewhere.op());
    assert_eq!(effect, other);
    assert!(foreign.control_signal(&handle, effect).is_err());
    assert!(d.claim_offer(&handle, effect).is_err());
    let local = d.control_signal(&handle, effect).unwrap();
    assert!(d.control_signal(&handle, effect).is_err());
    let outside = foreign.control_signal(&elsewhere, other).unwrap();
    let keep = handle.clone();
    let retried = d
        .write(move |tx| tx.begin_effect_kept(&keep, device()))
        .await;
    assert!(matches!(retried, Err(Error::Conflict(_))));
    let done = d
        .write(move |tx| {
            tx.settle_effect(effect, Settlement::Confirmed, None)?;
            let row = tx.finish_kept(&handle, Outcome::Succeeded(Some(b"quality")))?;
            assert!(tx.successor_publication(&handle, row.clone()).is_err());
            let proof = tx.control_publication(&handle, &row)?;
            Ok((row, proof))
        })
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 3);
    let (row, mut proof) = done.value;
    assert!(proof.consume(&outside, &row).is_err());
    let mut changed = row.clone();
    changed.outcome = Some(b"different".to_vec());
    assert!(proof.consume(&local, &changed).is_err());
    proof.consume(&local, &row).unwrap();
    assert!(proof.consume(&local, &row).is_err());
}

#[tokio::test]
async fn either_committed_end_fences_late_claim_while_rollback_restores_it() {
    let d = open(&db("control-closed"));
    let fx = fixture(&d).await;
    let (h, e) = begin(&d, fx, b"failed").await;
    d.write(move |tx| tx.settle_effect(e, Settlement::Failed, None))
        .await
        .unwrap();
    assert!(d.control_signal(&h, e).is_err());
    let (h, e) = begin(&d, fx, b"cancelled").await;
    let keep = h.clone();
    d.write(move |tx| tx.finish_kept(&keep, Outcome::Cancelled(None)))
        .await
        .unwrap();
    assert!(d.control_signal(&h, e).is_err());
    let (h, e) = begin(&d, fx, b"lost").await;
    let (op, rev) = (h.op(), h.revision());
    d.write(move |tx| tx.close_operation(op, OperationState::Committing, rev, Close::Unknown))
        .await
        .unwrap();
    assert!(d.control_signal(&h, e).is_err());
    let (h, e) = begin(&d, fx, b"rollback").await;
    let failed = d
        .write(move |tx| {
            tx.settle_effect(e, Settlement::Failed, None)?;
            Err::<(), _>(Error::Storage)
        })
        .await;
    assert!(matches!(failed, Err(Error::Storage)));
    assert!(d.control_signal(&h, e).is_ok());
}
