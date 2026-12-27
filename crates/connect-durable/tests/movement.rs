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
    let base = fixture_tip(&d, fx).await;
    assert_eq!(fx.owner.get(), 1);
    let mut c = Connection::open(&path).unwrap();
    c.trace(Some(|sql| {
        let (all, inserts) = COUNTS.get();
        COUNTS.set((
            all + 1,
            inserts + usize::from(sql.starts_with("INSERT INTO durable_journal_")),
        ));
    }));
    assert!(d.next_application_sequence(&c).is_err());
    {
        let tx = c.transaction().unwrap();
        assert!(d.next_application_sequence(&tx).is_err());
    }
    {
        let mut foreign = Connection::open_in_memory().unwrap();
        let tx = foreign
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        assert!(d.next_application_sequence(&tx).is_err());
    }
    let mut provisional = c
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    provisional.set_drop_behavior(rusqlite::DropBehavior::Commit);
    let tx = connect_durable::MovementTransaction::new(provisional);
    assert_eq!(d.next_application_sequence(&tx).unwrap(), base + 1);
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
        assert_eq!(d.next_application_sequence(&tx).unwrap(), base + expected);
        d.append_confirmed_movement(&tx, &movement(id)).unwrap();
        assert_eq!(COUNTS.get(), (2, 2));
        tx.execute("INSERT INTO journal DEFAULT VALUES", [])
            .unwrap();
        assert_eq!(tx.commit().unwrap(), base + expected);
    }
    let next = d
        .write(|tx| tx.append_session_facts(&[movement("normal")]))
        .await
        .unwrap();
    assert_eq!(next.value, vec![base + 3]);
    assert_eq!(next.cost.data_statements(), 2);
    let duplicate = d
        .write(move |tx| tx.accept(intent(fx, b"topology_first")))
        .await;
    assert!(matches!(duplicate, Err(Error::Conflict(_))));
    let tx = connect_durable::MovementTransaction::new(
        c.transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap(),
    );
    assert_eq!(d.next_application_sequence(&tx).unwrap(), base + 4);
    d.append_confirmed_movement(&tx, &movement("topology_third"))
        .unwrap();
    assert_eq!(tx.commit().unwrap(), base + 4);
    d.close();
    let reopened = Durable::open(&path, config()).unwrap();
    let after = reopened
        .write(|tx| tx.append_session_facts(&[movement("reopened")]))
        .await
        .unwrap();
    assert_eq!(after.value, vec![base + 5]);
    // An ordinary event before and after the movement in the same
    // transaction must remain on its original side after reopening.
    let anchors = c
        .prepare("SELECT ordinary_anchor FROM durable_journal_facts WHERE seq>?1 ORDER BY seq")
        .unwrap()
        .query_map([base], |r| r.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(anchors, vec![1, 3, 4, 4, 4]);
    let rows = reopened
        .read(move |r| r.session_recovery(base, 10))
        .await
        .unwrap()
        .value;
    assert_eq!(
        rows.iter().map(|r| r.seq).collect::<Vec<_>>(),
        (base + 1..=base + 5).collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn movement_conflict_and_commit_refusal_cannot_publish_or_advance_a_second_writer() {
    let path = db("movement-refused");
    let d = Durable::open(&path, config()).unwrap();
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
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
    assert!(d.read(move |r| r.session_recovery(base, 10)).await.is_err());
    assert!(d.write(|_| Ok(())).await.is_err());
    d.close();
    let reopened = Durable::open(&path, config()).unwrap();
    // Only the original private admission survives. Both attempted
    // movement appends must leave the journal sequence untouched.
    let facts = reopened
        .read(move |r| r.session_recovery(base, 10))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].seq, base + 1);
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

#[tokio::test]
async fn one_topology_group_uses_two_inserts_and_adopts_every_original_together() {
    use connect_durable::session_journal::SUBJECT_TOPOLOGY_PROGRESS;
    thread_local! { static WRITES: Cell<usize> = const { Cell::new(0) }; }
    let path = db("movement-group");
    let d = Durable::open(&path, config()).unwrap();
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let mut c = Connection::open(&path).unwrap();
    c.trace(Some(|sql| {
        if sql.starts_with("INSERT ") || sql.starts_with("UPDATE ") || sql.starts_with("DELETE ") {
            WRITES.set(WRITES.get() + 1);
        }
    }));
    let mut group = vec![
        movement("topology_group"),
        movement("topology_progress_group_committing"),
        movement("topology_progress_group_completed"),
    ];
    for (i, notice) in group.iter_mut().enumerate().skip(1) {
        notice.subject_kind = SUBJECT_TOPOLOGY_PROGRESS;
        notice.revision = Some(2 + i as i64);
    }
    for name in ["topology_role_outgoing", "topology_role_incoming"] {
        let mut role = movement(name);
        role.subject_kind = connect_durable::session_journal::SUBJECT_ROLE_CHANGE;
        role.revision = Some(9);
        role.deliveries.push(Delivery {
            recipient_k: 2,
            membership_epoch: Some(5),
            projection: 1,
        });
        group.push(role);
    }
    for mismatch in 0..6 {
        let tx = connect_durable::MovementTransaction::new(
            c.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        let mut crossed = group.clone();
        match mismatch {
            0 => crossed[1].deliveries[0].recipient_k = 2,
            1 => crossed[2].session_k = Some(4),
            2 => crossed[2].actor_k = 2,
            3 => {
                crossed.pop();
            }
            4 => crossed[4].deliveries[1].membership_epoch = Some(6),
            _ => crossed[4].revision = Some(10),
        }
        assert!(d.append_confirmed_movement_group(&tx, &crossed).is_err());
        assert_eq!(WRITES.get(), 0);
    }
    for commit in [false, true] {
        let tx = connect_durable::MovementTransaction::new(
            c.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        WRITES.set(0);
        d.append_confirmed_movement_group(&tx, &group).unwrap();
        assert_eq!(WRITES.get(), 2);
        if commit {
            assert_eq!(tx.commit().unwrap(), base + 1);
        }
    }
    let claimed = d
        .write(move |tx| tx.accept(intent(fx, b"topology_progress_group_completed")))
        .await;
    assert!(matches!(claimed, Err(Error::Conflict(_))));
    let after = d
        .write(|tx| tx.append_session_facts(&[movement("after-group")]))
        .await
        .unwrap();
    assert_eq!(after.value, vec![base + 6]);
    d.close();
    let reopened = Durable::open(&path, config()).unwrap();
    let facts = reopened
        .read(move |read| read.session_recovery(base, 10))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 6);
    for (actual, expected) in facts.iter().zip(&group) {
        assert_eq!(&actual.fact, expected);
    }
}

#[tokio::test]
async fn incoming_decisions_never_escape_as_deliveries_or_cross_provider_groups() {
    use connect_durable::session_journal::{SUBJECT_INCOMING_CONTACT, SUBJECT_PROVIDER_EFFECT};
    use sha2::{Digest, Sha256};
    thread_local! {static INSERTS: Cell<usize>=const{Cell::new(0)};}
    let path = db("provider-private");
    let durable = Durable::open(&path, config()).unwrap();
    let _fx = fixture(&durable).await;
    let mut db = Connection::open(&path).unwrap();
    db.trace(Some(|sql| {
        if sql.starts_with("INSERT ") {
            INSERTS.set(INSERTS.get() + 1);
        }
    }));
    let mut call = movement("voice_pvoice_test_1");
    call.session_k = None;
    call.subject_kind = SUBJECT_PROVIDER_EFFECT;
    call.revision = Some(1);
    let mut decision = movement("resolve-private-hold");
    decision.deliveries.clear();
    decision.conversation_k = None;
    decision.subject_kind = SUBJECT_INCOMING_CONTACT;
    decision.subject_k = 4;
    decision.session_k = None;
    let Phase::Immediate { digest, .. } = &mut decision.phase else {
        panic!()
    };
    *digest = Sha256::digest(&decision.body).into();
    for flaw in 0..7 {
        let mut group = vec![call.clone(), decision.clone()];
        match flaw {
            0 => group[1].tenant_k += 1,
            1 => group[1].deliveries = call.deliveries.clone(),
            2 => group[1].conversation_k = Some(1),
            3 => group[1].body.push(0),
            4 => group[1].revision = Some(1),
            5 => group.reverse(),
            _ => group[0].revision = Some(2),
        }
        let tx = connect_durable::MovementTransaction::new(
            db.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        assert!(durable.append_application_group(&tx, &group).is_err());
        assert_eq!(INSERTS.get(), 0);
    }
    for (group, count) in [(vec![decision.clone()], 1), (vec![call, decision], 2)] {
        INSERTS.set(0);
        let tx = connect_durable::MovementTransaction::new(
            db.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        durable.append_application_group(&tx, &group).unwrap();
        assert_eq!(INSERTS.get(), count);
        drop(tx);
    }
}

#[tokio::test]
async fn dials_that_nobody_answered_are_freed_by_one_append() {
    use connect_durable::session_journal::SUBJECT_PRIVATE_CONSULTATION;
    use sha2::{Digest, Sha256};
    let path = db("freed-dials");
    let durable = Durable::open(&path, config()).unwrap();
    let _fx = fixture(&durable).await;
    let mut db = Connection::open(&path).unwrap();
    let freed = |call: i64| {
        let mut fact = movement(&format!("private_exec_sip_{call}_5"));
        fact.session_k = None;
        fact.subject_kind = SUBJECT_PRIVATE_CONSULTATION;
        fact.subject_k = call;
        fact.revision = Some(5);
        fact.deliveries.truncate(1);
        fact.deliveries[0].recipient_k = fact.actor_k;
        sealed(&mut fact, br#"{"sip":{"action":{"free":{}}}}"#);
        fact
    };
    fn sealed(fact: &mut Fact, body: &[u8]) {
        fact.body = body.to_vec();
        let Phase::Immediate { digest, .. } = &mut fact.phase else {
            panic!()
        };
        *digest = Sha256::digest(body).into();
    }
    for flaw in 0..6 {
        let mut group = vec![freed(11), freed(12), freed(13)];
        match flaw {
            0 => group[1].tenant_k += 1,
            1 => group[1].subject_k = 11,
            // Nothing but this decision may cross rooms.
            2 => sealed(&mut group[1], br#"{"sip":{"action":{"release":{}}}}"#),
            3 => group[1].revision = Some(1),
            4 => group[1].deliveries.clear(),
            _ => group[1].session_k = Some(1),
        }
        let tx = connect_durable::MovementTransaction::new(
            db.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        assert!(
            durable.append_application_group(&tx, &group).is_err(),
            "{flaw}"
        );
    }
    let tx = connect_durable::MovementTransaction::new(
        db.transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap(),
    );
    let group = [freed(11), freed(12), freed(13)];
    durable.append_application_group(&tx, &group).unwrap();
}

/// A two-statement trace alone cannot see a SELECT nested in the facts
/// INSERT. Refuse those reads at prepare time on both actual writers.
fn reject_legacy_reads(c: &Connection, armed: std::sync::Arc<std::sync::atomic::AtomicBool>) {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    c.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name:
                "operations" | "durable_operations" | "durable_tenants" | "durable_principals",
            ..
        } if armed.load(std::sync::atomic::Ordering::Acquire) => Authorization::Deny,
        _ => Authorization::Allow,
    }));
}

#[tokio::test]
async fn mounted_originals_refuse_legacy_reads_inside_both_inserts_and_preserve_names() {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    let path = db("mounted-originals");
    let armed = Arc::new(AtomicBool::new(false));
    let worker = armed.clone();
    let mut cfg = config();
    cfg.transition_journal = cfg.transition_journal.take().map(|journal| {
        journal.with_writer_setup(move |db| {
            reject_legacy_reads(db, worker.clone());
            true
        })
    });
    let d = Durable::open(&path, cfg).unwrap();
    let fx = fixture(&d).await;
    let mut c = Connection::open(&path).unwrap();
    let stale = Connection::open(&path).unwrap();
    let mut cached = stale
        .prepare("INSERT INTO operations VALUES('tenant-1','identity-1',?1)")
        .unwrap();
    cached.execute(["topology_prior"]).unwrap();
    let base = fixture_tip(&d, fx).await;
    // A failed inventory must not publish a truncated index or fence imports.
    assert!(d.mount_store_originals(0).is_err());
    cached.execute(["topology_prior_2"]).unwrap();
    d.mount_store_originals(12).unwrap();
    assert!(cached.execute(["topology_stale"]).is_err());
    assert!(stale
        .execute("UPDATE operations SET owner_id='new'", [])
        .is_err());
    assert!(stale.execute("DELETE FROM operations", []).is_err());
    reject_legacy_reads(&c, armed.clone());
    armed.store(true, Ordering::Release);
    assert!(c.prepare("SELECT operation_id FROM operations").is_err());
    assert!(matches!(
        d.write(|tx| tx.append_session_facts(&[movement("topology_prior")]))
            .await,
        Err(Error::Conflict(_))
    ));
    assert!(matches!(
        d.write(move |tx| tx.accept(intent(fx, b"topology_prior_2")))
            .await,
        Err(Error::Conflict(_))
    ));
    let worker = d
        .write(|tx| tx.append_session_facts(&[movement("topology_worker")]))
        .await
        .unwrap();
    assert_eq!(worker.value, vec![base + 1]);
    assert_eq!(worker.cost.data_statements(), 2);
    for id in ["topology_prior", "topology_worker"] {
        let tx = connect_durable::MovementTransaction::new(
            c.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        assert!(matches!(
            d.append_confirmed_movement(&tx, &movement(id)),
            Err(Error::Conflict(_))
        ));
    }
    let tx = connect_durable::MovementTransaction::new(
        c.transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap(),
    );
    d.append_confirmed_movement(&tx, &movement("topology_store"))
        .unwrap();
    assert_eq!(tx.commit().unwrap(), base + 2);
    assert!(matches!(
        d.write(|tx| tx.append_session_facts(&[movement("topology_store")]))
            .await,
        Err(Error::Conflict(_))
    ));
    armed.store(false, Ordering::Release);
    d.close();
    let reopened = Durable::open(&path, config()).unwrap();
    reopened.mount_store_originals(12).unwrap();
    for id in [
        "topology_prior",
        "topology_prior_2",
        "topology_worker",
        "topology_store",
    ] {
        assert!(matches!(
            reopened
                .write(move |tx| tx.append_session_facts(&[movement(id)]))
                .await,
            Err(Error::Conflict(_))
        ));
    }
}

#[tokio::test]
async fn mounted_originals_bind_late_principals_and_undo_failed_reservations() {
    let path = db("mounted-alias");
    let d = Durable::open(&path, config()).unwrap();
    let mut c = Connection::open(&path).unwrap();
    c.execute(
        "INSERT INTO operations VALUES('tenant-1','identity-1','topology_prior')",
        [],
    )
    .unwrap();
    d.mount_store_originals(20).unwrap();
    // The same numeric keys will be issued again. A rolled back alias must
    // never let the next principal borrow the first owner's scope.
    let failed: connect_durable::Result<_> = d
        .write(|tx| {
            let tenant = tx.provision_tenant("wrong")?;
            tx.provision_principal(tenant, "wrong")?;
            Err::<(), _>(Error::Forbidden("forced rollback"))
        })
        .await;
    assert!(matches!(failed, Err(Error::Forbidden(_))));
    let fx = fixture(&d).await;
    assert!(matches!(
        d.write(|tx| tx.append_session_facts(&[movement("topology_prior")]))
            .await,
        Err(Error::Conflict(_))
    ));
    let other = provisioned(&d, "tenant-1", "identity-2").await;
    let mut other_fact = movement("topology_prior");
    other_fact.actor_k = other.get();
    other_fact.deliveries[0].recipient_k = other.get();
    d.write(move |tx| tx.append_session_facts(&[other_fact]))
        .await
        .unwrap();
    let mut crossed = movement("topology_crossed");
    crossed.tenant_k += 1;
    assert!(matches!(
        d.write(move |tx| tx.append_session_facts(&[crossed])).await,
        Err(Error::Conflict(_))
    ));
    // A non-journal owner uses a binary key. It blocks a matching physical
    // movement after commit, while its rolled back sibling releases the ID.
    for (id, rollback) in [("topology_kept", false), ("topology_released", true)] {
        let result = d
            .write(move |tx| {
                let mut request = intent(fx, id.as_bytes());
                request.journal = Some(fx.conversation.get());
                tx.accept(request)?;
                if rollback {
                    return Err(Error::Forbidden("forced rollback"));
                }
                Ok(())
            })
            .await;
        if rollback {
            assert!(matches!(result, Err(Error::Forbidden(_))));
        } else {
            result.unwrap();
        }
        let tx = connect_durable::MovementTransaction::new(
            c.transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap(),
        );
        let attempt = d.append_confirmed_movement(&tx, &movement(id));
        if rollback {
            attempt.unwrap();
            tx.commit().unwrap();
        } else {
            assert!(matches!(attempt, Err(Error::Conflict(_))));
        }
    }
}
