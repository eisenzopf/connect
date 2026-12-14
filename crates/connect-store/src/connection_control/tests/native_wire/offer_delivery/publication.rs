//! A caller-supplied view is not proof that the command committed.
use super::*;

const DETAILS: &[u8] = br#"{"streams":["audio"],"stream_revision":5,"participant_revision":2}"#;

#[tokio::test]
async fn editable_committing_row_cannot_certify_activation() {
    let f = Fixture::new();
    let (db, _audience, handle, effect, lease) = original(&f).await;
    let op = handle.op();
    let original = db
        .read(move |reads| reads.operation_by_key(op))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(original.status().unwrap(), d::Status::Committing);
    let mut caller = original.clone();
    caller.state = d::OperationState::Succeeded;
    caller.revision += 1;
    caller.finished_at = Some(caller.updated_at);
    caller.outcome = Some(DETAILS.to_vec());
    let reported = lease.publish_ready(&caller);
    let actual = db
        .read(move |r| r.operation_by_key(op))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(actual, original);
    assert_eq!(
        db.read(move |r| r.effect(effect))
            .await
            .unwrap()
            .value
            .unwrap()
            .state,
        d::EffectState::Submitting
    );
    assert!(
        reported.is_err(),
        "a draft response published a still-Committing operation"
    );
    assert!(lease.candidate().is_ok());
}

#[tokio::test]
async fn successful_confirmation_cannot_be_relabelled_by_a_caller() {
    let f = Fixture::new();
    let (db, audience, handle, effect, lease) = original(&f).await;
    let ids = db.ids().clone();
    let guard = f.store.runtime_journal_unit(4).unwrap();
    let row = db
        .write_retained(move |tx| {
            let row = tx.finish_kept(&handle, d::Outcome::Succeeded(Some(DETAILS)))?;
            tx.settle_effect(effect, d::Settlement::Confirmed, None)?;
            tx.append_transition_journal(&audience.connection_events(&ids, &row, None).unwrap())?;
            Ok(row)
        })
        .await
        .unwrap()
        .value;
    drop(guard);
    let changes: &[fn(&mut d::OperationRecord)] = &[
        |row| row.revision += 1,
        |row| row.owner_epoch += 1,
        |row| row.journal = None,
        |row| row.accepted_at += 1,
        |row| row.accepted_revision += 1,
        |row| row.finished_at = None,
        |row| {
            Arc::make_mut(row.source.as_mut().unwrap())
                .session_id
                .push('x')
        },
        |row| {
            row.outcome = Some(
                br#"{"streams":["audio"],"stream_revision":6,"participant_revision":2}"#.to_vec(),
            )
        },
    ];
    for (index, change) in changes.iter().enumerate() {
        let mut changed = row.clone();
        change(&mut changed);
        assert!(
            lease.publish_ready(&changed).is_err(),
            "altered field {index} published"
        );
        assert!(lease.candidate().is_ok());
    }
    lease.publish_ready(&row).unwrap();
    assert!(lease.candidate().is_err());
    assert!(lease.publish_ready(&row).is_err());
}
