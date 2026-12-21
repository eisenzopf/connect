use super::*;

async fn refused(d: &Durable, request: &Request) {
    assert!(submit(d, request).await.is_err());
    assert!(read(d, request).await.unwrap().is_none());
}

#[tokio::test]
async fn same_epoch_reissue_uses_only_the_later_source_and_cannot_change_the_offer() {
    let path = db("reinvited");
    let d = open(&path);
    let f = Context::new(&d, 4).await;
    let request = f.on_accepted_session(&d).await;
    let first = exercise(&d, &request, 2).await;
    let mut pending = targets(&first);
    let old = pending.remove(0);
    let decline = f.request(
        "decline",
        1,
        Some(1),
        Action::Decline {
            source: old.source.clone(),
            reason: reason(486, "busy"),
        },
    );
    exercise(&d, &decline, 2).await;
    let reissue = f.request(
        "reinvite",
        2,
        Some(2),
        issue("sinv_again", vec![old.member.clone()]),
    );
    for field in 0..4 {
        let mut changed = reissue.clone();
        let Action::Issue {
            offer,
            invitation_id,
            ..
        } = &mut changed.action
        else {
            unreachable!()
        };
        match field {
            0 => offer.intent = "public".to_owned(),
            1 => offer.medium = "mixed".to_owned(),
            2 => offer.capabilities = serde_json::json!({"audio":["OPUS"]}),
            _ => invitation_id.clone_from(&old.source.invitation_id),
        }
        refused(&d, &changed).await;
    }
    let second = exercise(&d, &reissue, 2).await;
    assert_eq!(second.revision, 3);
    let fresh = targets(&second).remove(0);
    assert_eq!(fresh.member, old.member);
    assert_eq!(fresh.source.issuer, f.people[2]);
    assert_eq!(fresh.source.operation_id, b"reinvite");
    pending.insert(0, old.clone());
    refused(&d, &f.cancel(3, pending.clone())).await;
    refused(
        &d,
        &f.request(
            "wrong-decline",
            1,
            Some(3),
            Action::Decline {
                source: old.source,
                reason: reason(486, "busy"),
            },
        ),
    )
    .await;
    pending[0] = fresh;
    // The later issuer still has their own pending original.
    assert_eq!(pending[1].source.invitation_id, "sinv_original");
    refused(&d, &f.cancel(3, pending.clone())).await;
    let now = f.request(
        "fresh-decline",
        1,
        Some(3),
        Action::Decline {
            source: pending[0].source.clone(),
            reason: reason(486, "busy"),
        },
    );
    assert!(!exercise(&d, &now, 2).await.ended);
    let (other, targets) = f.pending_session(&d).await;
    let current = other.cancel(0, targets);
    let original = exercise(&d, &current, 2).await;
    assert!(original.ended);
    d.close();
    let d = open(&path);
    assert_eq!(read(&d, &current).await.unwrap(), Some(original.clone()));
    let mut changed = current.clone();
    changed.original.digest = [6; 32];
    assert!(matches!(
        submit(&d, &changed).await,
        Err(Error::Conflict(_))
    ));
    let mut changed = current.clone();
    let Action::Cancel { reason, .. } = &mut changed.action else {
        unreachable!()
    };
    reason.text.push('!');
    assert!(matches!(
        submit(&d, &changed).await,
        Err(Error::Conflict(_))
    ));
    assert_eq!(read(&d, &current).await.unwrap(), Some(original));
    assert_eq!(exercise(&d, &current, 0).await.revision, 1);
    assert_eq!(invitation_facts(&path), 7);
}

#[tokio::test]
async fn transaction_abort_after_the_last_delivery_leaves_no_stale_decision_or_reserved_id() {
    let path = db("invitation-rollback");
    let d = open(&path);
    let f = Context::new(&d, 3).await;
    let first = f.open();
    let pending = targets(&exercise(&d, &first, 2).await);
    let request = f.cancel(0, pending);
    let copy = request.clone();
    let rolled_back = d
        .write(move |tx| {
            tx.session_invitation(copy)?;
            tx.fault_abort_transaction();
            Ok(())
        })
        .await;
    assert!(rolled_back.is_err());
    assert!(read(&d, &request).await.unwrap().is_none());
    assert_eq!(count(&path, "durable_operations"), 0);
    assert_eq!(invitation_facts(&path), 1);
    assert_eq!(count(&path, "durable_journal_deliveries"), 3);
    let mut swallowed = request.clone();
    swallowed.audience.pop();
    assert!(d
        .write(move |tx| {
            assert!(tx.session_invitation(swallowed).is_err());
            Ok(())
        })
        .await
        .is_err());
    assert_eq!(count(&path, "durable_operations"), 0);
    d.close();
    let d = open(&path);
    let final_record = exercise(&d, &request, 2).await;
    assert!(final_record.ended);
    assert_eq!(count(&path, "durable_journal_deliveries"), 6);
    let mut late = request.clone();
    late.original.operation_id = b"late".to_vec();
    late.base_revision = Some(1);
    refused(&d, &late).await;
}

#[tokio::test]
async fn rejects_changed_tenant_actor_source_audience_and_revision_without_partial_rows() {
    let path = db("invitation-stale");
    let d = open(&path);
    let f = Context::new(&d, 3).await;
    let fx = f.fx;
    let other = d
        .write(move |tx| tx.new_session(fx.conversation, fx.new_session_key()))
        .await
        .unwrap()
        .value;
    let pending = targets(&exercise(&d, &f.open(), 2).await);
    let cancel = f.cancel(0, pending);
    for field in 0..10 {
        let mut bad = cancel.clone();
        let Action::Cancel { pending, .. } = &mut bad.action else {
            unreachable!()
        };
        match field {
            0 => bad.conversation_revision += 1,
            1 => bad.base_revision = Some(1),
            2 => bad.original.session = other,
            3 => bad.original.actor.epoch += 1,
            4 => {
                bad.audience.pop();
            }
            5 => pending[0].source.issuer.epoch += 1,
            6 => pending[0].source.operation_id.push(9),
            7 => pending[0].member.epoch += 1,
            8 => {
                pending.pop();
            }
            _ => {
                bad.original.actor.principal = connect_durable::PrincipalKey::new(
                    connect_durable::TenantKey::new(fx.tenant.get() + 1),
                    fx.owner.get(),
                )
            }
        }
        refused(&d, &bad).await;
    }
    assert_eq!(count(&path, "durable_operations"), 0);
    exercise(&d, &cancel, 2).await;
    let mut other_request = cancel.clone();
    other_request.original.session = other;
    assert!(read(&d, &other_request).await.is_err());
    assert!(submit(&d, &other_request).await.is_err());
}

#[tokio::test]
async fn a_maximum_audience_is_one_delivery_batch_and_one_target_batch() {
    let path = db("invitation-fanout");
    let d = open(&path);
    let mut f = Context::new(&d, 256).await;
    for member in &mut f.people {
        member.participant = format!("{:x>256}", member.participant);
    }
    let first = submit(&d, &f.open()).await.unwrap();
    assert_eq!(first.cost.data_statements(), 2);
    assert!(first.cost.vm_steps <= 28_000, "{:?}", first.cost);
    let close = f.cancel(0, targets(&first.value));
    let selected = lookup::key(&f, &targets(&first.value)[253]);
    let offered = lookup::fetch(&d, &selected).await.unwrap();
    assert_eq!(offered.cost.data_statements(), 0);
    assert!(offered.cost.vm_steps < 1000, "{:?}", offered.cost);
    assert!(offered.value.unwrap().decision.is_none());
    let result = submit(&d, &close).await.unwrap();
    let withdrawn = lookup::fetch(&d, &selected).await.unwrap();
    assert_eq!(withdrawn.cost.data_statements(), 0);
    assert!(withdrawn.cost.vm_steps < 1000, "{:?}", withdrawn.cost);
    assert_eq!(
        withdrawn.value.unwrap().decision.unwrap().command,
        Command::SessionCancel
    );
    println!("R2 256 issue={:?}, cancel={:?}", first.cost, result.cost);
    assert_eq!(result.cost.data_statements(), 2);
    assert!(result.cost.vm_steps <= 65_000, "{:?}", result.cost);
    assert_eq!(
        read(&d, &close).await.unwrap().as_ref(),
        Some(&result.value)
    );
    assert!(result.value.operation.outcome.unwrap().len() < 16_384);
    assert_eq!(invitation_facts(&path), 2);
    assert_eq!(count(&path, "durable_journal_deliveries"), 512);
}
