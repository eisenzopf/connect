//! A journal file that cannot grow: what the ordered writer answers and
//! what a restart finds. The fault hook limits the writer's own connection.
mod common;
use common::*;
use connect_durable::{
    session_journal::{Delivery, Fact, Phase, MAX_DELIVERIES, MAX_FACTS},
    Durable, Error,
};

/// One save that needs many new pages.
fn save(id: &str) -> Fact {
    Fact {
        tenant_k: 1,
        conversation_k: Some(2),
        session_k: Some(3),
        actor_k: 4,
        subject_kind: 7,
        subject_k: 3,
        revision: Some(1),
        occurred_ms: 1_700_000_000_000,
        phase: Phase::Immediate {
            mutation_id: id.into(),
            digest: DIGEST,
        },
        body: vec![1; 192],
        deliveries: (1..=MAX_DELIVERIES as i64)
            .map(|id| Delivery {
                recipient_k: id,
                membership_epoch: Some(1 + id % 8),
                projection: 1 + id % 2,
            })
            .collect(),
    }
}

async fn saved(d: &Durable) -> Vec<String> {
    d.read(|r| r.session_recovery(0, MAX_FACTS))
        .await
        .unwrap()
        .value
        .into_iter()
        .map(|entry| match entry.fact.phase {
            Phase::Immediate { mutation_id, .. } => mutation_id,
            other => panic!("unexpected phase {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn a_save_on_a_full_file_is_refused_absent_after_restart_and_accepted_once_there_is_room() {
    let path = db("full-file-lone");
    let d = open(&path);
    d.write(|tx| tx.append_session_facts(&[save("before")]))
        .await
        .unwrap();
    let limit = d.write(|tx| tx.fault_file_is_full()).await.unwrap().value;
    assert!(matches!(
        d.write(|tx| tx.append_session_facts(&[save("refused")]))
            .await,
        Err(Error::Storage)
    ));
    assert_eq!(saved(&d).await, ["before"]);
    d.close();

    // A restart finds nothing of the refused save. The new writer has its
    // own connection, so the file has room again without lifting anything.
    let d = open(&path);
    assert_eq!(saved(&d).await, ["before"]);
    d.close();

    // The same writer accepts the next save once the limit is lifted.
    let d = open(&path);
    let limit_again = d.write(|tx| tx.fault_file_is_full()).await.unwrap().value;
    assert_eq!(limit_again, limit);
    assert!(matches!(
        d.write(|tx| tx.append_session_facts(&[save("refused")]))
            .await,
        Err(Error::Storage)
    ));
    d.write(move |tx| tx.fault_file_has_room(limit))
        .await
        .unwrap();
    d.write(|tx| tx.append_session_facts(&[save("after")]))
        .await
        .unwrap();
    assert_eq!(saved(&d).await, ["before", "after"]);
    d.close();
    let d = open(&path);
    assert_eq!(saved(&d).await, ["before", "after"]);
    d.close();
}

#[tokio::test]
async fn a_file_that_fills_inside_a_group_refuses_every_later_save_and_acknowledges_only_what_a_restart_finds(
) {
    let path = db("full-file-group");
    let d = open(&path);
    d.write(|tx| tx.append_session_facts(&[save("before")]))
        .await
        .unwrap();
    // Four saves wait behind a running job and so form one group. The
    // second one finds the file full before it writes.
    let (release, blocker) = running_blocker(&d);
    let first = d
        .try_write(|tx| tx.append_session_facts(&[save("first")]))
        .unwrap();
    let second = d
        .try_write(|tx| {
            tx.fault_file_is_full()?;
            tx.append_session_facts(&[save("second")])
        })
        .unwrap();
    let third = d
        .try_write(|tx| tx.append_session_facts(&[save("third")]))
        .unwrap();
    let fourth = d
        .try_write(|tx| tx.append_session_facts(&[save("fourth")]))
        .unwrap();
    release.send(()).unwrap();
    blocker.wait().await.unwrap();
    let mut acknowledged = vec!["before".to_owned()];
    for (name, pending) in [
        ("first", first),
        ("second", second),
        ("third", third),
        ("fourth", fourth),
    ] {
        match pending.wait().await {
            Ok(_) => acknowledged.push(name.to_owned()),
            Err(error) => assert!(matches!(error, Error::Storage), "{name}: {error:?}"),
        }
    }
    // SQLite refuses the statement that needs the page and keeps the
    // transaction: the save that was complete before the file filled is
    // committed with the group, and every save from the full file on is
    // refused. Nothing is acknowledged that a restart does not find.
    assert_eq!(acknowledged, ["before", "first"]);
    assert_eq!(saved(&d).await, acknowledged);
    d.close();
    let d = open(&path);
    assert_eq!(saved(&d).await, acknowledged);
    d.close();
}

#[tokio::test]
async fn a_save_of_several_statements_that_meets_the_full_file_later_leaves_nothing_of_itself() {
    let path = db("full-file-statements");
    let d = open(&path);
    d.write(|tx| tx.append_session_facts(&[save("before")]))
        .await
        .unwrap();
    let (release, blocker) = running_blocker(&d);
    let first = d
        .try_write(|tx| tx.append_session_facts(&[save("first")]))
        .unwrap();
    // The second save writes a tenant, then finds the file full at its
    // next statement.
    let second = d
        .try_write(|tx| {
            let tenant = tx.provision_tenant("tenant-of-the-refused-save")?;
            assert!(tx
                .reads()
                .tenant_by_id("tenant-of-the-refused-save")?
                .is_some());
            tx.fault_file_is_full()?;
            tx.append_session_facts(&[save("second")])?;
            Ok(tenant)
        })
        .unwrap();
    release.send(()).unwrap();
    blocker.wait().await.unwrap();
    first.wait().await.unwrap();
    assert!(matches!(second.wait().await, Err(Error::Storage)));
    let tenant = |d: &Durable| {
        let pending = d
            .try_write(|tx| tx.reads().tenant_by_id("tenant-of-the-refused-save"))
            .unwrap();
        async move { pending.wait().await.unwrap().value }
    };
    assert!(tenant(&d).await.is_none());
    assert_eq!(saved(&d).await, ["before", "first"]);
    d.close();
    let d = open(&path);
    assert!(tenant(&d).await.is_none());
    assert_eq!(saved(&d).await, ["before", "first"]);
    d.close();
}
