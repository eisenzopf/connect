//! The live service cannot authorize a fresh activation from historical,
//! re-encoded, rolled-back or independently settled observations.
mod common;
use common::*;
use connect_durable::*;
use std::sync::{Arc, OnceLock};

fn effect() -> EffectIntent<'static> {
    EffectIntent {
        provider: Provider::DeviceSignal,
        provider_ref: None,
    }
}

async fn begin(d: &Durable) -> (Arc<Accepted>, EffectKey) {
    let fixture = fixture(d).await;
    let (handle, key) = d
        .write(move |tx| {
            let mut request = intent(fixture, b"takeover");
            request.journal = Some(17);
            let source = OperationSource {
                conversation_id: "room".into(),
                session_id: "session".into(),
                connection_id: Some("old".into()),
                expected_revision: Some(5),
                authority: Some(OperationAuthority::Replacement(ReplacementAuthority {
                    private_consultation: None,
                    transport: Some(ReplacementTransport::Native),
                    actor_participant_id: "participant".into(),
                    actor_epoch: 1,
                    initiator_identity: "owner".into(),
                    retained_identity: "peer".into(),
                    source_connection_id: "old".into(),
                    retained_connection_id: "retained".into(),
                    candidate_connection_id: Some("next".into()),
                    video: None,
                })),
            };
            let original = accepted(tx.accept_with_source(request, Some(&source))?);
            tx.begin_effect_kept(&original, effect())
        })
        .await
        .unwrap()
        .value;
    (Arc::new(handle), key)
}
const OK: Outcome<'static> = Outcome::Succeeded(Some(b"exact-publication"));

#[tokio::test]
async fn a_successor_requires_an_exact_result_and_confirmation_in_the_same_job() {
    let d = open(&db("move-commit"));
    let (handle, key) = begin(&d).await;
    let receipt = d
        .write(move |tx| {
            let done = tx.finish_kept(&handle, OK)?;
            assert!(tx.successor_publication(&handle, done.clone()).is_err());
            tx.settle_effect(key, Settlement::Confirmed, None)?;
            let mut changed = done.clone();
            changed.outcome = Some(b"other-target".to_vec());
            assert!(tx.successor_publication(&handle, changed).is_err());
            let receipt = tx.successor_publication(&handle, done.clone())?;
            assert!(tx.successor_publication(&handle, done).is_err());
            Ok(receipt)
        })
        .await
        .unwrap()
        .value;
    assert_eq!(receipt.record().state, OperationState::Succeeded);
    assert_eq!(
        receipt.consume(&d).unwrap().outcome.unwrap(),
        b"exact-publication"
    );
    d.close();
}

#[tokio::test]
async fn a_provisional_receipt_never_commits_by_retry_or_on_another_writer() {
    let d = open(&db("move-rollback"));
    let other = open(&db("move-foreign"));
    let (handle, key) = begin(&d).await;
    let (foreign, signal) = begin(&other).await;
    let leaked = Arc::new(OnceLock::new());
    let stored = leaked.clone();
    let original = handle.clone();
    let failed = d
        .write(move |tx| {
            tx.settle_effect(key, Settlement::Confirmed, None)?;
            let done = tx.finish_kept(&original, OK)?;
            assert!(stored
                .set(tx.successor_publication(&original, done)?)
                .is_ok());
            Err::<(), _>(Error::Storage)
        })
        .await;
    assert!(matches!(failed, Err(Error::Storage)));
    let confirmed = d
        .write(move |tx| {
            let done = tx.finish_kept(&handle, OK)?;
            tx.settle_effect(key, Settlement::Confirmed, None)?;
            tx.successor_publication(&handle, done)
        })
        .await
        .unwrap()
        .value;
    let unrelated = other
        .write(move |tx| {
            let done = tx.finish_kept(&foreign, OK)?;
            tx.settle_effect(signal, Settlement::Confirmed, None)?;
            tx.successor_publication(&foreign, done)
        })
        .await
        .unwrap()
        .value;
    assert!(Arc::try_unwrap(leaked)
        .ok()
        .unwrap()
        .into_inner()
        .unwrap()
        .consume(&d)
        .is_err());
    assert!(unrelated.consume(&d).is_err());
    assert!(confirmed.consume(&d).is_ok());
    d.close();
    other.close();
}

#[tokio::test]
async fn the_active_device_attempt_cannot_be_borrowed_by_a_prior_ticket() {
    let d = open(&db("move-retry"));
    let (first, key) = begin(&d).await;
    let prior = first.clone();
    let (retry, new) = d
        .write(move |tx| {
            tx.settle_effect(key, Settlement::Failed, None)?;
            tx.begin_effect_kept(&prior, effect())
        })
        .await
        .unwrap()
        .value;
    let receipt = d
        .write(move |tx| {
            let done = tx.finish_kept(&retry, OK)?;
            tx.settle_effect(new, Settlement::Confirmed, None)?;
            assert!(tx.successor_publication(&first, done.clone()).is_err());
            tx.successor_publication(&retry, done)
        })
        .await
        .unwrap()
        .value;
    assert!(receipt.consume(&d).is_ok());
    d.close();
}
