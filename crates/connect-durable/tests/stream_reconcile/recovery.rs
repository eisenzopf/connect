use super::*;

#[tokio::test]
async fn an_unissued_unconfirmed_or_unpublished_result_cannot_commit() {
    let path = db("require-publication");
    let d = open(&path);
    let fx = fixture(&d).await;
    let selected = parent(&d, fx, b"choice", Command::StreamSubscribe).await;
    let handle = Arc::new(
        d.write(move |tx| accept_child(tx, fx, ID, selected).map(accepted))
            .await
            .unwrap()
            .value,
    );
    let h = handle.clone();
    assert!(d
        .write(move |tx| tx.begin_effect_kept(
            &h,
            EffectIntent {
                provider: Provider::SipInitial,
                provider_ref: None
            }
        ))
        .await
        .is_err());
    let (handle, effect) = d
        .write(move |tx| tx.begin_effect_kept(&handle, device()))
        .await
        .unwrap()
        .value;
    let handle = Arc::new(handle);
    let h = handle.clone();
    assert!(
        d.write(move |tx| complete(tx, &h, effect)).await.is_err(),
        "nothing dispatched"
    );
    let signal = d.control_signal(&handle, effect).unwrap();
    for case in 0..4 {
        let h = handle.clone();
        let result = d
            .write(move |tx| {
                let row = tx.finish_kept(&h, Outcome::Succeeded(Some(b"result")))?;
                match case {
                    0 => (),
                    1 => {
                        tx.settle_effect(effect, Settlement::Confirmed, None)?;
                    }
                    2 => {
                        tx.settle_effect(effect, Settlement::Failed, None)?;
                        assert!(tx.control_publication(&h, &row).is_err());
                    }
                    _ => {
                        tx.settle_effect(effect, Settlement::Confirmed, None)?;
                        let mut changed = row.clone();
                        changed.operation_id.push(0);
                        assert!(tx.control_publication(&h, &changed).is_err());
                    }
                }
                Ok(())
            })
            .await;
        assert!(result.is_err(), "committed missing proof {case}");
        let op = d
            .read(move |r| r.operation(fx.owner, ID))
            .await
            .unwrap()
            .value
            .unwrap();
        assert_eq!(op.state, OperationState::Committing);
        assert_eq!(
            d.read(move |r| r.effect(effect))
                .await
                .unwrap()
                .value
                .unwrap()
                .state,
            EffectState::Submitting
        );
    }
    let h = handle.clone();
    let (send, lost) = std::sync::mpsc::channel();
    let failed = d
        .write(move |tx| {
            let staged = complete(tx, &h, effect)?;
            send.send(staged).map_err(|_| Error::Storage)?;
            tx.fault_abort_transaction();
            Ok(())
        })
        .await;
    assert!(failed.is_err());
    let (row, mut old_proof) = lost.recv().unwrap();
    assert!(old_proof.consume(&signal, &row).is_err());
    let (row, mut proof) = d
        .write(move |tx| complete(tx, &handle, effect))
        .await
        .unwrap()
        .value;
    proof.consume(&signal, &row).unwrap();
    assert_eq!(count(&path, "durable_operation_outcomes"), 2);
}

#[tokio::test]
async fn restart_preserves_the_same_parent_and_unknown_is_never_a_fresh_attempt() {
    let path = db("unknown-selection");
    let d = open(&path);
    let fx = fixture(&d).await;
    let selected = parent(&d, fx, b"choice", Command::StreamUnsubscribe).await;
    let initial = d
        .write(move |tx| accept_child(tx, fx, ID, selected).map(accepted))
        .await
        .unwrap()
        .value;
    let op = initial.op();
    d.close();
    let d = open(&path);
    let row = d
        .read(move |r| r.operation_by_key(op))
        .await
        .unwrap()
        .value
        .unwrap();
    let revision = row.revision;
    assert_eq!(row.source.as_ref().unwrap().subscription(), Some(selected));
    d.write(move |tx| {
        tx.close_operation(op, OperationState::Accepted, revision, Close::Interrupted)
    })
    .await
    .unwrap();
    let (handle, effect) = d
        .write(move |tx| {
            let admitted = accepted(accept_child(tx, fx, ID, selected)?);
            tx.begin_effect_kept(&admitted, device())
        })
        .await
        .unwrap()
        .value;
    assert_eq!(handle.op(), op);
    let _ = d.control_signal(&handle, effect).unwrap();
    d.close();
    let d = open(&path);
    assert!(d.control_signal(&handle, effect).is_err());
    let pending = d.read(|r| r.unfinished_operations()).await.unwrap().value;
    assert_eq!(pending.len(), 1);
    let row = pending.into_iter().next().unwrap();
    assert_eq!(row.source.as_ref().unwrap().subscription(), Some(selected));
    let unknown = d
        .write(move |tx| {
            tx.close_effect_unknown(effect, row.owner_epoch)?;
            tx.close_operation(op, row.state, row.revision, Close::Unknown)
        })
        .await
        .unwrap()
        .value;
    let rev = unknown.revision;
    assert!(d
        .write(move |tx| {
            assert!(tx
                .reconcile_operation(op, rev, Outcome::Succeeded(Some(b"forged")))
                .is_err());
            Ok(())
        })
        .await
        .is_err());
    let answer = d
        .write(move |tx| accept_child(tx, fx, ID, selected))
        .await
        .unwrap();
    assert!(matches!(answer.value,Accept::Replay(r) if r==unknown));
    let done = d
        .write(move |tx| {
            tx.reconcile_operation(
                op,
                rev,
                Outcome::Failed {
                    code: FailureCode::ProviderFailed,
                    payload: None,
                },
            )
        })
        .await
        .unwrap()
        .value;
    assert_eq!(done.source.unwrap().subscription(), Some(selected));
    assert_eq!(count(&path, "durable_external_effects"), 2);
}
