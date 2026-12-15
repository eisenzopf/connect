//! A real Store transaction shares the Rust allocation boundary with the
//! ordered worker. No movement should rebuild an index or re-seed from SQL.
mod common;
use common::*;
use connect_durable::session_journal::{Delivery, Fact, Phase};
use connect_durable::{Config, Durable, Error, TransitionJournal};
use rusqlite::{Connection, TransactionBehavior};
use std::cell::Cell;

fn config() -> Config {
    Config {
        transition_journal: Some(TransitionJournal::new(
            |db| {
                db.execute_batch(
                "CREATE TABLE IF NOT EXISTS operations(tenant_id TEXT, owner_id TEXT, operation_id TEXT,
                  UNIQUE(tenant_id,owner_id,operation_id));
                 CREATE TABLE IF NOT EXISTS journal(seq INTEGER PRIMARY KEY AUTOINCREMENT);",
            ).is_ok()
            },
            |_, _| Ok(None),
            |_, _: &[i64]| Ok(0),
            std::mem::size_of_val,
        )),
        ..metered()
    }
}

fn movement(id: &str) -> Fact {
    Fact {
        tenant_k: 1,
        actor_k: 1,
        conversation_k: Some(1),
        session_k: Some(3),
        subject_kind: 7,
        subject_k: 3,
        revision: Some(2),
        occurred_ms: 1_700_000_000_000,
        phase: Phase::Immediate {
            mutation_id: id.into(),
            digest: DIGEST,
        },
        body: vec![9; 32],
        deliveries: vec![Delivery {
            recipient_k: 1,
            membership_epoch: Some(1),
            projection: 1,
        }],
    }
}

#[tokio::test]
async fn shared_sequence_survives_movement_rollback_adoption_and_reopen_without_a_seed_read() {
    thread_local! { static COUNTS: Cell<(usize,usize)> = const { Cell::new((0,0)) }; }
    let path = db("movement-sequence");
    let d = Durable::open(&path, config()).unwrap();
    let fx = fixture(&d).await;
    assert_eq!(fx.owner.get(), 1);
    let mut c = Connection::open(&path).unwrap();
    c.trace(Some(|sql| {
        let (all, inserts) = COUNTS.get();
        COUNTS.set((
            all + 1,
            inserts + usize::from(sql.starts_with("INSERT INTO durable_journal_")),
        ));
    }));
    let mut provisional = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    provisional.set_drop_behavior(rusqlite::DropBehavior::Commit);
    let tx = connect_durable::MovementTransaction::new(provisional);
    tx.execute("INSERT INTO journal DEFAULT VALUES", [])
        .unwrap();
    d.append_confirmed_movement(&tx, &movement("topology_first"))
        .unwrap();
    drop(tx);

    for (id, expected) in [("topology_first", 1), ("topology_second", 2)] {
        let tx = connect_durable::MovementTransaction::new(
            c.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        tx.execute("INSERT INTO journal DEFAULT VALUES", [])
            .unwrap();
        COUNTS.set((0, 0));
        d.append_confirmed_movement(&tx, &movement(id)).unwrap();
        assert_eq!(COUNTS.get(), (2, 2));
        tx.execute("INSERT INTO journal DEFAULT VALUES", [])
            .unwrap();
        assert_eq!(tx.commit().unwrap(), expected);
    }
    let next = d
        .write(|tx| tx.append_session_facts(&[movement("normal")]))
        .await
        .unwrap();
    assert_eq!(next.value, vec![3]);
    assert_eq!(next.cost.data_statements(), 2);
    let duplicate = d
        .write(move |tx| tx.accept(intent(fx, b"topology_first")))
        .await;
    assert!(matches!(duplicate, Err(Error::Conflict(_))));
    let tx = connect_durable::MovementTransaction::new(
        c.transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap(),
    );
    d.append_confirmed_movement(&tx, &movement("topology_third"))
        .unwrap();
    assert_eq!(tx.commit().unwrap(), 4);
    d.close();
    let reopened = Durable::open(&path, config()).unwrap();
    let after = reopened
        .write(|tx| tx.append_session_facts(&[movement("reopened")]))
        .await
        .unwrap();
    assert_eq!(after.value, vec![5]);
    // An ordinary event before and after the movement in the same
    // transaction must remain on its original side after reopening.
    let anchors = c
        .prepare("SELECT ordinary_anchor FROM durable_journal_facts ORDER BY seq")
        .unwrap()
        .query_map([], |r| r.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(anchors, vec![1, 3, 4, 4, 4]);
    let rows = reopened
        .read(|r| r.session_recovery(0, 10))
        .await
        .unwrap()
        .value;
    assert_eq!(
        rows.iter().map(|r| r.seq).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5]
    );
}

#[tokio::test]
async fn movement_conflict_and_commit_refusal_cannot_publish_or_advance_a_second_writer() {
    let path = db("movement-refused");
    let d = Durable::open(&path, config()).unwrap();
    let fx = fixture(&d).await;
    let accepted = accept(&d, fx, "topology_collision").await;
    let op = accepted.op();
    let d = std::sync::Arc::new(d);
    let wait = d.clone();
    let waiter = tokio::spawn(async move { wait.wait_outcome(accepted.op()).await });
    tokio::task::yield_now().await;
    d.read(|_| Ok(())).await.unwrap();
    let mut c = Connection::open(&path).unwrap();
    let tx = connect_durable::MovementTransaction::new(
        c.transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap(),
    );
    assert!(matches!(
        d.append_confirmed_movement(&tx, &movement("topology_collision")),
        Err(Error::Conflict(_))
    ));
    drop(tx);
    c.commit_hook(Some(|| true));
    let tx = connect_durable::MovementTransaction::new(
        c.transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap(),
    );
    d.append_confirmed_movement(&tx, &movement("topology_refused"))
        .unwrap();
    assert!(matches!(tx.commit(), Err(Error::Storage)));
    let ended = tokio::time::timeout(std::time::Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(ended, Err(Error::Closed)));
    let d = std::sync::Arc::try_unwrap(d).ok().unwrap();
    assert!(d.read(|r| r.session_recovery(0, 10)).await.is_err());
    assert!(d.write(|_| Ok(())).await.is_err());
    d.close();
    let reopened = Durable::open(&path, config()).unwrap();
    // Only the original private admission survives. Both attempted
    // movement appends must leave the journal sequence untouched.
    let facts = reopened
        .read(|r| r.session_recovery(0, 10))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].seq, 1);
    assert_eq!(
        facts[0].fact.subject_kind,
        connect_durable::session_journal::SUBJECT_RECEIPT
    );
    assert_eq!(facts[0].fact.subject_k, op.get());
    assert!(facts[0].fact.deliveries.is_empty());
    assert_eq!(
        reopened
            .read(move |r| r.operation(fx.owner, b"topology_collision"))
            .await
            .unwrap()
            .value
            .unwrap()
            .op,
        op
    );
}
