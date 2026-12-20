//! A replacement has no immediate journal append. Its terminal delivery
//! must fit before the original can issue any external effect.
use super::*;
use d::statement_probe::count_here;
use std::sync::Arc;

fn held(store: &Store) -> u64 {
    crate::session_control::ending::budget::pending(&store.connection().unwrap()).0
}

#[derive(Clone)]
struct Request {
    intent: d::AcceptIntent<'static>,
    source: d::OperationSource,
}

impl Request {
    async fn new(store: &Store, db: &d::Durable, id: &str, cid: &str, reserve: u16) -> Self {
        let tenant = store.identity_durable_keys(id).unwrap().tenant_id;
        let issuer = id.to_owned();
        let owner = db
            .write(move |tx| {
                let tenant = tx.reads().tenant_by_id(&tenant)?.unwrap();
                Ok(tx.reads().principal_by_id(tenant, &issuer)?.unwrap())
            })
            .await
            .unwrap()
            .value;
        Self {
            intent: d::AcceptIntent {
                owner,
                operation_id: b"replace-1",
                command: d::Command::ConnectionReplace,
                digest: &[1; 32],
                session: None,
                terminal_reserve: Some(reserve),
                expires_at: Some(i64::MAX),
                journal: store.conversation_key(cid).unwrap(),
            },
            source: d::OperationSource {
                conversation_id: cid.to_owned(),
                session_id: "session".into(),
                connection_id: Some("source".into()),
                expected_revision: Some(1),
                authority: Some(d::OperationAuthority::Replacement(
                    d::ReplacementAuthority {
                        transport: Some(d::ReplacementTransport::Native),
                        actor_participant_id: "actor".into(),
                        actor_epoch: 1,
                        initiator_identity: id.to_owned(),
                        retained_identity: "peer".into(),
                        source_connection_id: "source".into(),
                        retained_connection_id: "retained".into(),
                        candidate_connection_id: None,
                        video: None,
                    },
                )),
            },
        }
    }

    fn accept(self, tx: &mut d::Tx<'_>) -> d::Result<d::Accept> {
        tx.accept_with_source(self.intent, Some(&self.source))
    }
}

#[tokio::test]
async fn one_short_refuses_and_an_exact_fit_excludes_competing_writers_until_finish() {
    for (reserve, deliveries) in [(1, 1), (2, 1), (3, 2)] {
        for available in [deliveries - 1, deliveries] {
            let (_dir, mut store, id, _, cid) = fixture();
            let before = count(&store);
            store.limits.journal_events = before + available;
            store = store.reopened_for_test();
            let db = writer(&store);
            let request = Request::new(&store, &db, &id, &cid, reserve).await;
            let first = request.clone();
            let result = db.write(move |tx| first.accept(tx)).await;
            assert_eq!(count(&store), before);
            if available < deliveries {
                assert!(matches!(result, Err(d::Error::Busy)));
                assert_eq!(held(&store), 0);
                assert_eq!(db.counters().live_operations, 0);
                continue;
            }
            let d::Accept::New(handle) = result.unwrap().value else {
                panic!("new replacement");
            };
            let replay = db.write(move |tx| request.accept(tx)).await.unwrap();
            assert!(matches!(replay.value, d::Accept::Replay(_)));
            assert_eq!(held(&store), deliveries);
            assert!(!fits_one(&store));
            let extra = entry("rt-ordinary", &id, &cid);
            assert_eq!(
                store
                    .append_runtime_journal(std::slice::from_ref(&extra))
                    .unwrap_err()
                    .code,
                "capacity-exceeded"
            );
            let result = db
                .write(move |tx| tx.append_transition_journal(&[extra]))
                .await;
            assert!(matches!(result, Err(d::Error::Busy)));
            let rows: Vec<_> = (0..deliveries)
                .map(|n| entry(&format!("rt-finish-{n}"), &id, &cid))
                .collect();
            let handle = Arc::new(handle);
            let attempt = handle.clone();
            let mut excess = rows.clone();
            excess.push(entry("rt-excess", &id, &cid));
            // A swallowed append error must still abort the terminal write.
            let result = db
                .write(move |tx| {
                    tx.finish_kept(&attempt, d::Outcome::Cancelled(None))?;
                    let _ = tx.append_transition_journal(&excess);
                    Ok(())
                })
                .await;
            assert!(matches!(result, Err(d::Error::Busy)));
            assert_eq!(held(&store), deliveries);
            assert_eq!(count(&store), before);
            db.write(move |tx| {
                tx.finish_kept(&handle, d::Outcome::Cancelled(None))?;
                let (result, cost) = count_here(|| tx.append_transition_journal(&rows));
                result?;
                assert_eq!(cost.statements, 1, "no new admission for a held finish");
                assert_eq!(cost.writes, 1);
                assert_eq!(cost.journal_writes, 1);
                assert_eq!(cost.bodies, 0);
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(held(&store), 0);
            assert_eq!(count(&store), before + deliveries);
            assert!(!fits_one(&store));
        }
    }
}

#[tokio::test]
async fn a_dropped_reply_cannot_leak_a_provisional_hold_or_free_a_committed_one() {
    let (_dir, mut store, id, _, cid) = fixture();
    let before = count(&store);
    store.limits.journal_events = before + 1;
    store = store.reopened_for_test();
    let db = writer(&store);
    let request = Request::new(&store, &db, &id, &cid, 2).await;
    let first = request.clone();
    let (admitted, observed) = tokio::sync::oneshot::channel();
    drop(
        db.try_write(move |tx| {
            let d::Accept::New(_) = first.accept(tx)? else {
                panic!("new replacement");
            };
            admitted.send(()).unwrap();
            Err::<(), _>(d::Error::Invalid("rollback admission"))
        })
        .unwrap(),
    );
    observed.await.unwrap();
    db.write(|_| Ok(())).await.unwrap();
    assert_eq!(held(&store), 0);
    assert_eq!(db.counters().live_operations, 0);
    assert!(fits_one(&store));

    let handle = db.write(move |tx| request.accept(tx)).await.unwrap().value;
    let d::Accept::New(handle) = handle else {
        panic!("new replacement");
    };
    let handle = Arc::new(handle);
    let original = handle.clone();
    let row = entry("rt-finish", &id, &cid);
    let retry = row.clone();
    let (appended, observed) = tokio::sync::oneshot::channel();
    drop(
        db.try_write(move |tx| {
            tx.finish_kept(&original, d::Outcome::Cancelled(None))?;
            tx.append_transition_journal(&[row])?;
            appended.send(()).unwrap();
            Err::<(), _>(d::Error::Invalid("rollback finish"))
        })
        .unwrap(),
    );
    observed.await.unwrap();
    db.write(|_| Ok(())).await.unwrap();
    assert_eq!(held(&store), 1);
    assert!(!fits_one(&store));
    assert_eq!(count(&store), before);
    drop(
        db.try_write(move |tx| {
            tx.finish_kept(&handle, d::Outcome::Cancelled(None))?;
            tx.append_transition_journal(&[retry])
        })
        .unwrap(),
    );
    db.write(|_| Ok(())).await.unwrap();
    assert_eq!(held(&store), 0);
    assert_eq!(count(&store), before + 1);
}

#[tokio::test]
async fn shared_admission_cannot_omit_authority_address_or_a_valid_terminal_reserve() {
    let (_dir, store, id, _, cid) = fixture();
    let db = writer(&store);
    let request = Request::new(&store, &db, &id, &cid, 2).await;
    for case in 0..5 {
        let mut bad = request.clone();
        let result = db
            .write(move |tx| {
                match case {
                    0 => {
                        let _ = tx.accept(bad.intent);
                        return Ok(());
                    }
                    1 => bad.source.authority = None,
                    2 => bad.intent.journal = None,
                    3 => bad.intent.terminal_reserve = Some(0),
                    _ => bad.intent.terminal_reserve = Some(258),
                }
                let _ = bad.accept(tx);
                Ok(())
            })
            .await;
        assert!(matches!(result, Err(d::Error::Invalid(_))), "case {case}");
        assert_eq!(held(&store), 0);
        assert_eq!(db.counters().live_operations, 0);
    }
}

#[tokio::test]
async fn closeout_and_reconciliation_cannot_spend_the_same_hold_twice() {
    let (_dir, mut store, id, _, cid) = fixture();
    let before = count(&store);
    store.limits.journal_events = before + 1;
    store = store.reopened_for_test();
    let db = writer(&store);
    let request = Request::new(&store, &db, &id, &cid, 2).await;
    let d::Accept::New(handle) = db.write(move |tx| request.accept(tx)).await.unwrap().value else {
        panic!("new replacement");
    };
    let first = entry("rt-unknown", &id, &cid);
    let second = entry("rt-reconciled", &id, &cid);
    let result = db
        .write(move |tx| {
            let (begun, _) = tx.begin_effect_kept(
                &handle,
                d::EffectIntent {
                    provider: d::Provider::DeviceSignal,
                    provider_ref: None,
                },
            )?;
            let unknown = tx.close_operation(
                begun.op(),
                d::OperationState::Committing,
                begun.revision(),
                d::Close::Unknown,
            )?;
            tx.append_transition_journal(&[first])?;
            tx.reconcile_operation(unknown.op, unknown.revision, d::Outcome::Cancelled(None))?;
            tx.append_transition_journal(&[second])
        })
        .await;
    assert!(matches!(result, Err(d::Error::Busy)));
    assert_eq!(held(&store), 1);
    assert_eq!(count(&store), before);
}

#[tokio::test]
async fn restart_closeout_cannot_spend_or_release_a_retry_of_the_same_operation() {
    let (_dir, store, id, _, cid) = fixture();
    let db = writer(&store);
    let request = Request::new(&store, &db, &id, &cid, 2).await;
    let first = request.clone();
    let d::Accept::New(old) = db.write(move |tx| first.accept(tx)).await.unwrap().value else {
        panic!("initial acceptance");
    };
    let path = store.path().to_owned();
    drop(db);
    drop(store);

    let mut store = Store::open_owned_for_test(&path, Limits::default()).unwrap();
    let before = count(&store);
    store.limits.journal_events = before + 2;
    store = store.reopened_for_test();
    let db = writer(&store);
    assert_eq!(held(&store), 0);
    let key = old.op();
    let revision = old.revision();
    let close_and_retry = move |tx: &mut d::Tx<'_>, retry: Request| -> d::Result<d::Accepted> {
        tx.close_operation(
            key,
            d::OperationState::Accepted,
            revision,
            d::Close::Interrupted,
        )?;
        let d::Accept::New(handle) = retry.accept(tx)? else {
            panic!("retry acceptance");
        };
        assert_eq!(handle.op(), key);
        assert!(handle.revision() > revision);
        Ok(handle)
    };
    let retry = request.clone();
    let excess = [
        entry("rt-closeout", &id, &cid),
        entry("rt-excess", &id, &cid),
    ];
    let one = excess[0].clone();
    let error = db
        .write(move |tx| {
            let _new = close_and_retry(tx, retry)?;
            tx.append_transition_journal(&excess)
        })
        .await;
    assert!(matches!(error, Err(d::Error::Busy)));
    assert_eq!(held(&store), 0);
    assert_eq!(count(&store), before);
    let new = db
        .write(move |tx| {
            let new = close_and_retry(tx, request)?;
            tx.append_transition_journal(&[one])?;
            Ok(new)
        })
        .await
        .unwrap()
        .value;
    assert_eq!(held(&store), 1);
    assert!(!fits_one(&store));

    let finish = entry("rt-finish", &id, &cid);
    db.write(move |tx| {
        tx.finish(new, d::Outcome::Cancelled(None))?;
        tx.append_transition_journal(&[finish])
    })
    .await
    .unwrap();
    assert_eq!(held(&store), 0);
    assert_eq!(count(&store), before + 2);
}
