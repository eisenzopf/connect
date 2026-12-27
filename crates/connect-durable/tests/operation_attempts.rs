//! An operation's record lists what was attempted outside for it. The list is
//! folded from the journal: live, after a refused job and after a restart it is
//! the same, and it names nothing of the provider.
mod common;
use common::*;
use connect_durable::*;
#[path = "support/movement_fixture.rs"]
mod movement_fixture;
use movement_fixture::*;

fn shown(d: &Durable, fx: Fixture) -> Vec<(EffectKey, Provider, EffectState)> {
    use movement_ledger::SessionLookup;
    match d.committed_session_operation(fx.owner, b"move").unwrap() {
        SessionLookup::Found { row, .. } => row
            .attempts
            .iter()
            .map(|a| (a.effect, a.provider, a.state))
            .collect(),
        _ => panic!("the operation is not committed"),
    }
}
/// The published copy and the worker's own read must agree.
async fn both(d: &Durable, fx: Fixture) -> Vec<(EffectKey, Provider, EffectState)> {
    let published = shown(d, fx);
    let read = d
        .read(move |r| r.operation(fx.owner, b"move"))
        .await
        .unwrap();
    assert_eq!(read.cost.data_statements(), 0);
    let read: Vec<_> = read
        .value
        .unwrap()
        .attempts
        .iter()
        .map(|a| (a.effect, a.provider, a.state))
        .collect();
    assert_eq!(read, published);
    // The state stands in two places in memory, the row's list and the
    // attempt's own record. One fold step sets both, so they never differ.
    let keys: Vec<_> = published.iter().map(|a| a.0).collect();
    let records = d
        .read(move |r| {
            keys.iter()
                .map(|key| r.effect(*key))
                .collect::<Result<Vec<_>>>()
        })
        .await
        .unwrap()
        .value;
    for (listed, record) in published.iter().zip(records) {
        let record = record.expect("a listed attempt has its record");
        assert_eq!(
            (record.effect, record.provider, record.state),
            *listed,
            "the list and the attempt record differ"
        );
    }
    published
}
const SIGNAL: Provider = Provider::DeviceSignal;

#[tokio::test]
async fn a_record_lists_its_attempt_from_dispatch_to_confirmation_and_after_a_restart() {
    let path = db("attempts-one");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    assert_eq!(both(&d, fx).await, []);
    prepare(&d, &h).await;
    assert_eq!(both(&d, fx).await, [], "setup is not an attempt");
    let (h, k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    assert_eq!(both(&d, fx).await, [(k, SIGNAL, EffectState::Submitting)]);
    d.close();
    let d = installed(&path);
    assert_eq!(both(&d, fx).await, [(k, SIGNAL, EffectState::Submitting)]);
    d.close();
    // A fresh fixture: the first one was closed while its attempt was open.
    let path = db("attempts-one-done");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    prepare(&d, &h).await;
    let (h, k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let done = d.write(move |tx| finish(tx, &h, k, 9)).await.unwrap().value;
    let confirmed = [(k, SIGNAL, EffectState::Confirmed)];
    assert_eq!(both(&d, fx).await, confirmed);
    // The record the finishing job returned, and the one a waiter is
    // handed, already say what was committed.
    assert_eq!(done.attempts[0].state, EffectState::Confirmed);
    assert_eq!(d.wait_outcome(done.op).await.unwrap().attempts.len(), 1);
    assert_eq!(
        d.wait_outcome(done.op).await.unwrap().attempts[0].state,
        EffectState::Confirmed
    );
    d.close();
    let d = installed(&path);
    assert_eq!(both(&d, fx).await, confirmed);
    for table in ["durable_operations", "durable_external_effects"] {
        assert_eq!(count(&path, table), 0, "{table}");
    }
}

#[tokio::test]
async fn a_refused_job_leaves_the_list_as_it_was() {
    let path = db("attempts-undo");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let h = std::sync::Arc::new(accepted(
        d.write(move |tx| admit(tx, fx)).await.unwrap().value,
    ));
    prepare(&d, &h).await;
    let refused = h.clone();
    assert!(d
        .write(move |tx| {
            issue(tx, &refused)?;
            Err::<(), _>(Error::Invalid("refused after the attempt"))
        })
        .await
        .is_err());
    assert_eq!(both(&d, fx).await, []);
    let again = h.clone();
    let (h2, k) = d.write(move |tx| issue(tx, &again)).await.unwrap().value;
    let submitting = [(k, SIGNAL, EffectState::Submitting)];
    assert_eq!(both(&d, fx).await, submitting);
    // A settlement that is rolled back does not show either.
    let h2 = std::sync::Arc::new(h2);
    let stale = h2.clone();
    assert!(d.write(move |tx| finish(tx, &stale, k, 3)).await.is_err());
    assert_eq!(both(&d, fx).await, submitting);
    d.close();
    let d = installed(&path);
    assert_eq!(both(&d, fx).await, submitting);
}

#[tokio::test]
async fn every_try_of_a_retried_move_is_listed_in_order_with_its_own_end() {
    let path = db("attempts-retry");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    prepare(&d, &h).await;
    let (h, first) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let (h, second) = d
        .write(move |tx| {
            tx.settle_effect(first, Settlement::Failed, None)?;
            issue(tx, &h)
        })
        .await
        .unwrap()
        .value;
    assert_eq!(
        both(&d, fx).await,
        [
            (first, SIGNAL, EffectState::Failed),
            (second, SIGNAL, EffectState::Submitting)
        ]
    );
    d.write(move |tx| finish(tx, &h, second, 9)).await.unwrap();
    let ended = [
        (first, SIGNAL, EffectState::Failed),
        (second, SIGNAL, EffectState::Confirmed),
    ];
    assert_eq!(both(&d, fx).await, ended);
    d.close();
    let d = installed(&path);
    assert_eq!(both(&d, fx).await, ended);
}

#[tokio::test]
async fn a_record_keeps_the_first_and_the_latest_of_many_tries() {
    let path = db("attempts-many");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    prepare(&d, &h).await;
    let (mut h, mut k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let mut keys = vec![k];
    for _ in 1..70 {
        (h, k) = d
            .write(move |tx| {
                tx.settle_effect(k, Settlement::Failed, None)?;
                issue(tx, &h)
            })
            .await
            .unwrap()
            .value;
        keys.push(k);
    }
    let expected: Vec<_> = std::iter::once(keys[0])
        .chain(keys[7..].iter().copied())
        .collect();
    assert_eq!(expected.len(), MAX_ATTEMPTS);
    let listed = |all: Vec<(EffectKey, Provider, EffectState)>| {
        assert!(all[..63].iter().all(|a| a.2 == EffectState::Failed));
        assert_eq!(all[63].2, EffectState::Submitting);
        all.into_iter().map(|a| a.0).collect::<Vec<_>>()
    };
    assert_eq!(listed(both(&d, fx).await), expected);
    d.close();
    let d = installed(&path);
    assert_eq!(listed(both(&d, fx).await), expected);
}

#[tokio::test]
async fn an_attempt_closed_as_unknown_after_a_restart_is_listed_as_unknown() {
    let path = db("attempts-unknown");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    prepare(&d, &h).await;
    let (h, k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let op = h.op();
    d.close();
    let d = installed(&path);
    d.write(move |tx| {
        let e = tx.reads().effect(k)?.unwrap();
        let row = tx.close_operation(op, OperationState::Committing, 2, Close::Unknown)?;
        tx.append_transition_journal(&[delivery(&row, "unknown")])?;
        tx.close_effect_unknown(k, e.owner_epoch)?;
        Ok(())
    })
    .await
    .unwrap();
    let unknown = [(k, SIGNAL, EffectState::Unknown)];
    assert_eq!(both(&d, fx).await, unknown);
    d.close();
    let d = installed(&path);
    assert_eq!(both(&d, fx).await, unknown);
}
