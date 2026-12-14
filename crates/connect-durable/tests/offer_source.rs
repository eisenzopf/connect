//! Offers and moves share a single operation ID namespace and row layout.
mod common;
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
