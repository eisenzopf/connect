use super::*;

#[tokio::test]
async fn a_provisional_selection_proof_cannot_commit_before_dispatch_and_confirmation() {
    for command in [Command::StreamSubscribe, Command::StreamUnsubscribe] {
        let path = db("selection-proof");
        let d = open(&path);
        let fx = fixture(&d).await;
        let handle = Arc::new(
            d.write(move |tx| {
                tx.accept_with_source(
                    request(fx, b"choice", command),
                    Some(&parent_source(command)),
                )
                .map(accepted)
            })
            .await
            .unwrap()
            .value,
        );
        let h = handle.clone();
        assert!(d
            .write(move |tx| tx.finish_kept(&h, Outcome::Succeeded(Some(b"no device"))))
            .await
            .is_err());
        let h = handle.clone();
        assert!(d
            .write(move |tx| tx.begin_effect_kept(
                &h,
                EffectIntent {
                    provider: Provider::Assistant,
                    provider_ref: None
                }
            ))
            .await
            .is_err());
        let (begun, effect) = d
            .write(move |tx| tx.begin_effect_kept(&handle, device()))
            .await
            .unwrap()
            .value;
        let held = Arc::new(begun);
        let h = held.clone();
        let (send, reply) = std::sync::mpsc::channel();
        // An aborted closure may observe a tentative proof. It cannot make
        // it valid by dispatching the original after the failed commit.
        let failed = d
            .write(move |tx| {
                send.send(complete(tx, &h, effect)?)
                    .map_err(|_| Error::Storage)?;
                Ok(())
            })
            .await;
        assert!(matches!(failed, Err(Error::Conflict(_))));
        let (stale, mut lost) = reply.recv().unwrap();
        let signal = d.control_signal(&held, effect).unwrap();
        assert!(lost.consume(&signal, &stale).is_err());
        let h = held.clone();
        assert!(d
            .write(move |tx| {
                tx.finish_kept(&h, Outcome::Succeeded(Some(b"result")))?;
                tx.settle_effect(effect, Settlement::Confirmed, None)?;
                Ok(())
            })
            .await
            .is_err());
        assert_eq!(count(&path, "durable_operation_outcomes"), 0);
        let (row, mut receipt) = d
            .write(move |tx| complete(tx, &held, effect))
            .await
            .unwrap()
            .value;
        assert!(lost.consume(&signal, &row).is_err());
        receipt.consume(&signal, &row).unwrap();
        let _ = start(&d, fx, row.op).await;
    }
}

#[tokio::test]
async fn a_confirmed_sibling_cannot_discharge_another_selection_in_the_same_job() {
    let path = db("different-selection");
    let d = open(&path);
    let fx = fixture(&d).await;
    let (left, first) = begin_selection(&d, fx, b"left", Command::StreamSubscribe).await;
    let (right, second) = begin_selection(&d, fx, b"right", Command::StreamUnsubscribe).await;
    let a = d.control_signal(&left, first).unwrap();
    let b = d.control_signal(&right, second).unwrap();
    let l = left.clone();
    let r = right.clone();
    let failed = d
        .write(move |tx| {
            let (done, _) = complete(tx, &l, first)?;
            let other = tx.finish_kept(&r, Outcome::Succeeded(Some(b"result")))?;
            tx.settle_effect(second, Settlement::Confirmed, None)?;
            assert!(tx.control_publication(&l, &done).is_err());
            assert!(tx.control_publication(&l, &other).is_err());
            Ok(())
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(count(&path, "durable_operation_outcomes"), 0);
    let ((first, mut p), (second, mut q)) = d
        .write(move |tx| Ok((complete(tx, &left, first)?, complete(tx, &right, second)?)))
        .await
        .unwrap()
        .value;
    assert!(p.consume(&b, &first).is_err());
    assert!(q.consume(&a, &second).is_err());
    p.consume(&a, &first).unwrap();
    q.consume(&b, &second).unwrap();
    assert_eq!(count(&path, "durable_operation_outcomes"), 2);
}
