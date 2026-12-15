use super::*;

#[tokio::test]
async fn expired_reconciliation_replays_before_looking_up_the_retired_selection() {
    let path = db("expired-reconciliation");
    let mut d = open(&path);
    let fx = fixture(&d).await;
    let selection = parent(&d, fx, b"choice", Command::StreamSubscribe).await;
    let child = d
        .write(move |tx| accept_child(tx, fx, ID, selection).map(accepted))
        .await
        .unwrap()
        .value;
    d.write(move |tx| tx.finish(child, Outcome::Cancelled(None)))
        .await
        .unwrap();
    d.close_period().await.unwrap();
    assert_eq!(d.purge_operations(i64::MAX, 8).await.unwrap().removed, 2);
    for reopen in [false, true] {
        if reopen {
            d.close();
            d = open(&path);
        }
        assert!(matches!(
            d.write(move |tx| accept_child(tx, fx, ID, selection)).await,
            Err(Error::Gone)
        ));
        assert!(matches!(
            d.write(move |tx| {
                let mut changed = request(fx, ID, Command::StreamReconcile);
                changed.digest = &OTHER_DIGEST;
                tx.accept_with_source(changed, Some(&child_source(selection)))
            })
            .await,
            Err(Error::Conflict(_))
        ));
        assert_eq!(d.counters().live_operations, 0);
    }
    d.close();
}

#[tokio::test]
async fn resolving_an_uncertain_selection_does_not_publish_a_new_route() {
    let path = db("late-selection");
    let d = open(&path);
    let fx = fixture(&d).await;
    let (handle, effect) = begin_selection(&d, fx, b"choice", Command::StreamSubscribe).await;
    let _signal = d.control_signal(&handle, effect).unwrap();
    let op = handle.op();
    let closed = d
        .write(move |tx| {
            tx.lose_effect_outcome(effect)?;
            tx.close_operation(
                op,
                OperationState::Committing,
                handle.revision(),
                Close::Unknown,
            )
        })
        .await
        .unwrap()
        .value;
    let repaired = d
        .write(move |tx| {
            tx.settle_effect(effect, Settlement::Confirmed, None)?;
            tx.reconcile_operation(op, closed.revision, Outcome::Succeeded(Some(b"historical")))
        })
        .await
        .unwrap()
        .value;
    assert_eq!(repaired.revision, repaired.accepted_revision + 3);
    assert_eq!(repaired.status().unwrap(), Status::Succeeded);
    assert!(d
        .write(move |tx| accept_child(tx, fx, ID, op))
        .await
        .is_err());
    assert_eq!(count(&path, "durable_operations"), 1);
}

#[tokio::test]
async fn a_new_original_must_match_the_exact_signed_selection() {
    let path = db("scope");
    let d = open(&path);
    let fx = fixture(&d).await;
    let other = principals(&d, fx, "another", 1).await[0];
    let choice = parent(&d, fx, b"choice", Command::StreamSubscribe).await;
    let alternate = parent(&d, fx, b"alternate", Command::StreamUnsubscribe).await;
    for n in 0..17 {
        let mut intent = request(fx, ID, Command::StreamReconcile);
        let mut source = child_source(choice);
        let Some(OperationAuthority::Reconcile {
            actor,
            subscription,
        }) = &mut source.authority
        else {
            unreachable!()
        };
        match n {
            0 => intent.owner = other,
            1 => {
                intent.owner =
                    PrincipalKey::new(TenantKey::new(fx.tenant.get() + 1), fx.owner.get())
            }
            2 => intent.journal = Some(5),
            3 => intent.journal = None,
            4 => intent.session = Some(fx.session),
            5 => intent.expires_at = None,
            6 => source.conversation_id.push('x'),
            7 => source.session_id.push('x'),
            8 => source.connection_id = None,
            9 => source.connection_id = Some("another".into()),
            10 => source.expected_revision = Some(6),
            11 => source.expected_revision = None,
            12 => actor.actor_participant_id.push('x'),
            13 => actor.actor_epoch += 1,
            14 => actor.initiator_identity.push('x'),
            15 => *subscription = OpKey::from_raw(0),
            _ => *subscription = OpKey::from_raw(alternate.get() + 1),
        }
        let denied = d
            .write(move |tx| tx.accept_with_source(intent, Some(&source)))
            .await;
        assert!(denied.is_err(), "accepted changed scope {n}");
    }
    assert!(d
        .write(move |tx| tx.accept(request(fx, ID, Command::StreamReconcile)))
        .await
        .is_err());
    assert!(d
        .write(move |tx| tx.accept_with_source(
            request(fx, ID, Command::StreamReconcile),
            Some(&parent_source(Command::StreamSubscribe))
        ))
        .await
        .is_err());
    assert!(d
        .write(move |tx| tx.accept_with_source(
            request(fx, ID, Command::StreamSubscribe),
            Some(&child_source(choice))
        ))
        .await
        .is_err());
    assert_eq!(count(&path, "durable_operations"), 2);
    let row = d
        .write(move |tx| {
            let h = accepted(accept_child(tx, fx, ID, choice)?);
            tx.finish(h, Outcome::Cancelled(None))
        })
        .await
        .unwrap()
        .value;
    assert_eq!(row.source.as_ref().unwrap().subscription(), Some(choice));
    for n in 0..3 {
        let mut intent = request(fx, ID, Command::StreamReconcile);
        let mut source = child_source(choice);
        match n {
            0 => source = child_source(alternate),
            1 => intent.digest = &OTHER_DIGEST,
            _ => intent.session = Some(fx.session),
        }
        assert!(matches!(
            d.write(move |tx| tx.accept_with_source(intent, Some(&source)))
                .await,
            Err(Error::Conflict(_))
        ));
    }
    assert_eq!(count(&path, "durable_operations"), 3);
}

#[tokio::test]
async fn a_wrong_command_incomplete_or_unconfirmed_selection_never_supplies_the_parent() {
    let path = db("parents");
    let d = open(&path);
    let fx = fixture(&d).await;
    let wrong = parent(&d, fx, b"update", Command::ConnectionUpdate).await;
    let direct = d
        .write(move |tx| {
            let command = Command::StreamSubscribe;
            let h = accepted(tx.accept(request(fx, b"direct", command))?);
            tx.finish(h, Outcome::Succeeded(Some(b"no attempt")))
        })
        .await
        .unwrap()
        .value
        .op;
    let failed = d
        .write(move |tx| {
            let command = Command::StreamUnsubscribe;
            let h = accepted(tx.accept_with_source(
                request(fx, b"cancelled", command),
                Some(&parent_source(command)),
            )?);
            tx.finish(h, Outcome::Cancelled(None))
        })
        .await
        .unwrap()
        .value
        .op;
    let (open, effect) = begin_selection(&d, fx, b"committing", Command::StreamSubscribe).await;
    for candidate in [wrong, direct, failed, open.op()] {
        // Even a caller swallowing a refusal after its INSERT cannot commit it.
        let denied = d
            .write(move |tx| {
                assert!(accept_child(tx, fx, ID, candidate).is_err());
                Ok(())
            })
            .await;
        assert!(denied.is_err());
    }
    let key = open.op();
    let signal = d.control_signal(&open, effect).unwrap();
    let (row, mut proof) = d
        .write(move |tx| complete(tx, &open, effect))
        .await
        .unwrap()
        .value;
    proof.consume(&signal, &row).unwrap();
    let result = d
        .write(move |tx| {
            let mut later = child_source(key);
            later.expected_revision = Some(8);
            tx.accept_with_source(request(fx, ID, Command::StreamReconcile), Some(&later))
        })
        .await
        .unwrap();
    assert!(matches!(result.value, Accept::New(_)));
    assert_eq!(count(&path, "durable_operations"), 5);
}

#[tokio::test]
async fn storage_class_command_and_parent_order_are_rechecked_on_every_cold_read() {
    let path = db("wrong-class");
    let d = open(&path);
    let fx = fixture(&d).await;
    let key = parent(&d, fx, b"choice", Command::StreamSubscribe).await;
    let op = d
        .write(move |tx| accept_child(tx, fx, ID, key).map(accepted))
        .await
        .unwrap()
        .value
        .op();
    d.close();
    let raw = Connection::open(&path).unwrap();
    for value in ["NULL", "x'01'", "'1'", "1.0", "0", "-5", "op_k", "op_k+1"] {
        raw.execute(
            &format!("UPDATE durable_operations SET media_reservation={value} WHERE op_k=?1"),
            [op.get()],
        )
        .unwrap();
        let d = open(&path);
        assert!(
            d.read(move |r| r.operation(fx.owner, ID)).await.is_err(),
            "{value}"
        );
        assert!(
            d.read(|r| r.unfinished_operations()).await.is_err(),
            "{value}"
        );
        d.close();
    }
    for command in [
        Command::ConnectionReplace,
        Command::StreamSubscribe,
        Command::StreamUnsubscribe,
        Command::ConnectionEnd,
    ] {
        raw.execute(
            "UPDATE durable_operations SET media_reservation=?1,command=?2 WHERE op_k=?3",
            params![key.get(), command, op.get()],
        )
        .unwrap();
        let d = open(&path);
        assert!(
            d.read(move |r| r.operation(fx.owner, ID)).await.is_err(),
            "{command:?}"
        );
        d.close();
    }
}
