//! A public name cannot refer to two retained offers. An operation ID
//! remains scoped to its principal, including after loss of the process.
mod common;
use common::*;
use connect_durable::*;

fn claim(
    tx: &mut Tx<'_>,
    fx: Fixture,
    owner: PrincipalKey,
    operation: &[u8],
    connection: &str,
) -> Result<Accept> {
    let source = OperationSource {
        conversation_id: "conversation".into(),
        session_id: "session".into(),
        connection_id: Some(connection.into()),
        expected_revision: Some(0),
        authority: Some(OperationAuthority::Offer(OfferAuthority {
            actor_participant_id: "member".into(),
            actor_epoch: 1,
            initiator_identity: "issuer".into(),
        })),
    };
    tx.accept_with_source(
        AcceptIntent {
            owner,
            command: Command::ConnectionOffer,
            journal: Some(77),
            ..intent(fx, operation)
        },
        Some(&source),
    )
}

#[tokio::test]
async fn an_original_name_rejects_new_operations_and_principals_without_blocking_replay() {
    for command in Command::ALL {
        assert_eq!(command.code() < 2, *command == Command::ConnectionOffer);
    }
    assert_eq!(Command::ConnectionOffer.code(), 1);
    assert_eq!(Command::ConnectionReplace.code(), 2);
    let path = db("offer-name");
    let writer = open(&path);
    let fx = fixture(&writer).await;
    let other = provisioned(&writer, "tenant-1", "second").await;
    let issued = writer
        .write(move |tx| claim(tx, fx, fx.owner, b"first", "name").map(accepted))
        .await
        .unwrap();
    assert_eq!(issued.cost.data_statements(), 1);
    let handle = issued.value;
    let earlier = writer
        .write(move |tx| tx.finish(handle, Outcome::Succeeded(None)))
        .await
        .unwrap()
        .value;
    writer.close();
    let writer = open(&path);
    for (owner, op) in [(fx.owner, b"second".as_slice()), (other, b"first")] {
        let collision = writer
            .write(move |tx| claim(tx, fx, owner, op, "name"))
            .await;
        assert!(matches!(collision, Err(Error::Conflict(_))));
    }
    let replay = writer
        .write(move |tx| claim(tx, fx, fx.owner, b"first", "name"))
        .await
        .unwrap();
    assert_eq!(replay.cost.data_statements(), 2);
    assert!(matches!(replay.value,Accept::Replay(row) if row==earlier));
    let distinct = writer
        .write(move |tx| claim(tx, fx, other, b"first", "other-name"))
        .await
        .unwrap();
    assert!(matches!(distinct.value, Accept::New(_)));
    writer.close();
}

#[tokio::test]
async fn a_rolled_back_offer_does_not_occupy_a_name() {
    let path = db("offer-name-rollback");
    let writer = open(&path);
    let fx = fixture(&writer).await;
    let aborted = writer
        .write(move |tx| {
            claim(tx, fx, fx.owner, b"first", "name")?;
            Err::<(), _>(Error::Storage)
        })
        .await;
    assert!(matches!(aborted, Err(Error::Storage)));
    let result = writer
        .write(move |tx| claim(tx, fx, fx.owner, b"second", "name"))
        .await
        .unwrap();
    assert!(matches!(result.value, Accept::New(_)));
    writer.close();
}
