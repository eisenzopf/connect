//! One internal reconciliation follows a confirmed public stream selection.
mod common;
#[path = "stream_reconcile/publication.rs"]
mod publication;
#[path = "stream_reconcile/recovery.rs"]
mod recovery;
#[path = "stream_reconcile/scope.rs"]
mod scope;

use common::*;
use connect_durable::*;
use rusqlite::{params, Connection};
use std::sync::Arc;

const ID: &[u8] = b"reconcile-1";

fn actor() -> OfferAuthority {
    OfferAuthority {
        actor_participant_id: "member".into(),
        actor_epoch: 7,
        initiator_identity: "original".into(),
    }
}

fn source(authority: OperationAuthority) -> OperationSource {
    OperationSource {
        conversation_id: "room".into(),
        session_id: "session".into(),
        connection_id: Some("active".into()),
        expected_revision: Some(7),
        authority: Some(authority),
    }
}

fn request<'a>(fx: Fixture, id: &'a [u8], command: Command) -> AcceptIntent<'a> {
    AcceptIntent {
        command,
        terminal_reserve: None,
        expires_at: Some(i64::MAX),
        journal: Some(4),
        session: None,
        ..intent(fx, id)
    }
}

fn device() -> EffectIntent<'static> {
    EffectIntent {
        provider: Provider::DeviceSignal,
        provider_ref: None,
    }
}

fn parent_source(command: Command) -> OperationSource {
    source(match command {
        Command::StreamSubscribe => OperationAuthority::Subscribe(actor()),
        Command::StreamUnsubscribe => OperationAuthority::Unsubscribe(actor()),
        Command::ConnectionUpdate => OperationAuthority::Update(actor()),
        _ => panic!("invalid fixture"),
    })
}

fn child_source(parent: OpKey) -> OperationSource {
    source(OperationAuthority::Reconcile {
        actor: actor(),
        subscription: parent,
    })
}

async fn begin_selection(
    d: &Durable,
    fx: Fixture,
    id: &'static [u8],
    command: Command,
) -> (Arc<Accepted>, EffectKey) {
    let done = d
        .write(move |tx| {
            let handle = accepted(
                tx.accept_with_source(request(fx, id, command), Some(&parent_source(command)))?,
            );
            tx.begin_effect_kept(&handle, device())
        })
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 3);
    (Arc::new(done.value.0), done.value.1)
}

fn complete(
    tx: &mut Tx<'_>,
    handle: &Accepted,
    effect: EffectKey,
) -> Result<(OperationRecord, ControlPublication)> {
    // Same ordering as the signed Session writer.
    let row = tx.finish_kept(handle, Outcome::Succeeded(Some(b"result")))?;
    tx.settle_effect(effect, Settlement::Confirmed, None)?;
    let proof = tx.control_publication(handle, &row)?;
    Ok((row, proof))
}

async fn parent(d: &Durable, fx: Fixture, id: &'static [u8], command: Command) -> OpKey {
    let (handle, effect) = begin_selection(d, fx, id, command).await;
    let signal = d.control_signal(&handle, effect).unwrap();
    let (row, mut proof) = d
        .write(move |tx| complete(tx, &handle, effect))
        .await
        .unwrap()
        .value;
    proof.consume(&signal, &row).unwrap();
    row.op
}

fn accept_child(tx: &mut Tx<'_>, fx: Fixture, id: &[u8], parent: OpKey) -> Result<Accept> {
    tx.accept_with_source(
        request(fx, id, Command::StreamReconcile),
        Some(&child_source(parent)),
    )
}

async fn start(d: &Durable, fx: Fixture, subscription: OpKey) -> (Arc<Accepted>, EffectKey) {
    let begun = d
        .write(move |tx| {
            let handle = accepted(accept_child(tx, fx, ID, subscription)?);
            tx.begin_effect_kept(&handle, device())
        })
        .await
        .unwrap();
    println!("stream.reconcile accept + parent + begin {:?}", begun.cost);
    assert_eq!(begun.cost.data_statements(), 4);
    (Arc::new(begun.value.0), begun.value.1)
}

#[tokio::test]
async fn the_exact_public_selection_survives_restart_and_purge_without_a_second_dispatch() {
    for command in [Command::StreamSubscribe, Command::StreamUnsubscribe] {
        let path = db("reconciliation");
        let d = open(&path);
        let fx = fixture(&d).await;
        let subscription = parent(&d, fx, b"choice", command).await;
        let public = IdCodec::new(&TEST_SECRET).unwrap().encode(subscription);
        d.close_period().await.unwrap();
        let (handle, effect) = start(&d, fx, subscription).await;
        assert_eq!(handle.control().unwrap().source, child_source(subscription));
        assert!(d.claim_offer(&handle, effect).is_err());
        let signal = d.control_signal(&handle, effect).unwrap();
        assert!(d.control_signal(&handle, effect).is_err());
        let again = handle.clone();
        assert!(d
            .write(move |tx| tx.begin_effect_kept(&again, device()))
            .await
            .is_err());
        let finished = d
            .write(move |tx| complete(tx, &handle, effect))
            .await
            .unwrap();
        println!("stream.reconcile successful finish {:?}", finished.cost);
        assert_eq!(finished.cost.data_statements(), 3);
        let (row, mut proof) = finished.value;
        assert_eq!(row.command, Command::StreamReconcile);
        let mut altered = row.clone();
        altered.source = Some(Arc::new(child_source(row.op)));
        assert!(proof.consume(&signal, &altered).is_err());
        proof.consume(&signal, &row).unwrap();
        assert!(proof.consume(&signal, &row).is_err());
        assert_eq!(d.purge_operations(i64::MAX, 8).await.unwrap().removed, 1);
        d.close();
        let db = Connection::open(&path).unwrap();
        db.execute_batch("VACUUM").unwrap();
        let (kind,key):(String,i64)=db.query_row(
            "SELECT typeof(media_reservation),media_reservation FROM durable_operations WHERE op_k=?1",
            [row.op.get()],|r|Ok((r.get(0)?,r.get(1)?))
        ).unwrap();
        assert_eq!(kind, "integer");
        assert_eq!(key, subscription.get());
        drop(db);
        let d = open(&path);
        let status = d.read(move |r| r.operation(fx.owner, ID)).await.unwrap();
        assert_eq!(status.cost.data_statements(), 1);
        let saved = status.value.unwrap();
        assert_eq!(saved, row);
        let key = saved.source.as_ref().unwrap().subscription().unwrap();
        assert_eq!(IdCodec::new(&TEST_SECRET).unwrap().encode(key), public);
        let replay = d
            .write(move |tx| accept_child(tx, fx, ID, subscription))
            .await
            .unwrap();
        assert_eq!(replay.cost.data_statements(), 2);
        assert!(matches!(replay.value,Accept::Replay(original) if original==row));
        assert!(d
            .write(move |tx| accept_child(tx, fx, b"fresh", subscription))
            .await
            .is_err());
        assert_eq!(count(&path, "durable_operations"), 1);
        assert_eq!(count(&path, "durable_external_effects"), 2);
    }
}
