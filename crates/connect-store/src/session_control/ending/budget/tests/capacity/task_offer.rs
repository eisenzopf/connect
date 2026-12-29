//! ALIGN-050. One installed task writer competes with the ordered offer
//! writer. Every audit below uses a separate, read-only view of the ledger.
use super::*;
use connect_protocol::tasks::{
    TaskCommand, TaskDefinition, TaskOutcome, TaskPermission, TaskRequest, TaskScope, TaskState,
};
use durable::session_journal::{SUBJECT_DEVICE, SUBJECT_WORK};
use std::sync::Barrier;

fn create(f: &Fixture) -> TaskRequest {
    TaskRequest::new(TaskCommand::Create {
        request_id: "racing-task".into(),
        definition: TaskDefinition {
            conversation_id: f.member.conversation_id.clone(),
            scope: TaskScope {
                sms_enrollments: vec![],
                operations: vec![TaskPermission::Send],
                recipients: vec![f.member.identity_id.clone()],
            },
            expires_at: crate::now() + 600,
            initiating_event_id: None,
        },
    })
}

/// This fixture writes one private task and one single-recipient offer.
/// Count actual delivery addresses and task records. Fold the latest task
/// and offer states independently of the installed Rust reservation book.
fn audit(f: &Fixture) -> (u64, u64, u64, u64) {
    let c = &f.writer;
    let addresses: u64 = c
        .query_row("SELECT COUNT(*) FROM durable_journal_deliveries", [], |r| {
            r.get(0)
        })
        .unwrap();
    let mut tasks = c
        .prepare("SELECT body FROM durable_journal_facts WHERE subject_kind=?1 ORDER BY seq")
        .unwrap();
    let mut private = 0u64;
    let mut live = 0;
    for bytes in tasks
        .query_map([SUBJECT_WORK], |r| r.get::<_, Vec<u8>>(0))
        .unwrap()
    {
        let envelope: serde_json::Value = serde_json::from_slice(&bytes.unwrap()).unwrap();
        let TaskOutcome::Record(task) =
            serde_json::from_value(envelope["decision"]["outcome"].clone()).unwrap()
        else {
            panic!("expected task record")
        };
        assert_eq!(task.revision, private);
        live = u64::from(!task.state.is_terminal());
        private += 1;
    }
    let mut offers = c
        .prepare(
            "SELECT f.body,d.recipient_k FROM durable_journal_facts f
          JOIN durable_journal_deliveries d ON d.seq=f.seq
         WHERE f.subject_kind=?1 ORDER BY f.seq",
        )
        .unwrap();
    let mut held = 0;
    let mut deliveries = 0;
    for entry in offers
        .query_map([SUBJECT_DEVICE], |r| {
            Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, i64>(1)?))
        })
        .unwrap()
    {
        let (body, recipient) = entry.unwrap();
        let projection = durable::device_ledger::projection(&body, recipient)
            .unwrap()
            .unwrap();
        let data: serde_json::Value = serde_json::from_str(&projection.data_json).unwrap();
        assert_eq!(data["operation_id"], "installed-offer");
        held = match data["state"].as_str().unwrap() {
            "accepted" => 3, // two finish rows plus one retirement
            "unknown" => 1,  // the registered device still needs retirement
            other => panic!("unexpected device state {other}"),
        };
        deliveries += 1;
    }
    assert_eq!(addresses, ROOM.0 + deliveries);
    let historical = crate::tasks::budget::fold(c).unwrap();
    let ordinary = (historical.events + live, historical.receipts + live);
    assert_eq!(budget(&f.store).0, ordinary);
    let journal = (addresses + private + held, ROOM.1 + private);
    assert_eq!(pending(&f.store.connection().unwrap()), journal);
    assert_eq!(promised(&f.store), held);
    let used = (ordinary.0 + journal.0, ordinary.1 + journal.1);
    assert!(used.0 <= f.store.limits().journal_events);
    assert!(used.1 <= f.store.limits().operation_receipts);
    (used.0, used.1, deliveries, private)
}

#[tokio::test]
async fn installed_task_and_offer_share_promises_through_abort_race_and_restart() {
    if !isolated(
        "task_offer::installed_task_and_offer_share_promises_through_abort_race_and_restart",
    ) {
        return;
    }
    // At four spare events exactly one can win. At six both fit and
    // neither can spend the other's terminal delivery.
    for free in [4, 6] {
        let f = Fixture::new(free);
        let key = f
            .store
            .issue(
                &f.member.identity_id,
                crate::Scope::operator(),
                crate::now() + 3600,
            )
            .unwrap()
            .id;
        let request = create(&f);
        let db = f.db();
        let device = Device::new(&f, &db).await;
        let before = audit(&f);
        let rejected = device.clone();
        assert!(matches!(
            db.write(move |tx| rejected.admit(tx, false)).await,
            Err(Error::Forbidden(_))
        ));
        assert!(!db.device_name_taken("installed-connection").unwrap());
        assert_eq!(audit(&f), before, "aborted group leaked capacity");

        let barrier = Arc::new(Barrier::new(2));
        let start = barrier.clone();
        let task = tokio::task::spawn_blocking(move || {
            start.wait();
            let result = f.store.execute_task(&key, &request);
            (f, key, request, result)
        });
        let offer = device.clone();
        barrier.wait();
        let accepted = db.write(move |tx| offer.admit(tx, true)).await;
        let (mut f, key, request, result) = task.await.unwrap();
        let wins = u64::from(result.is_ok()) + u64::from(accepted.is_ok());
        assert_eq!(wins, if free == 4 { 1 } else { 2 });
        let (events, _, deliveries, private) = audit(&f);
        assert_eq!(private, u64::from(result.is_ok()));
        assert_eq!(deliveries, u64::from(accepted.is_ok()));
        assert_eq!(events, before.0 + 4 * deliveries + 2 * private);

        // Regardless of which writer won, no second four-event offer fits.
        // Force a fresh fold on the worker connection, which has no Store
        // handle of its own. The mounted task promise must survive the epoch.
        f.limits.book.invalidate_occupancy();
        {
            let tx = f.writer.transaction_with_behavior(Immediate).unwrap();
            assert!(matches!(
                f.limits.reserve_offer(&tx, OpKey::from_raw(88), 1, 2, 1),
                Err(Error::Busy)
            ));
            tx.rollback().unwrap();
        }
        assert_eq!(audit(&f).0, events);
        let cancel = match result {
            Ok(TaskOutcome::Record(task)) => {
                assert_eq!(task.state, TaskState::Ready);
                Some(TaskRequest::new(TaskCommand::Cancel {
                    request_id: "reserved-cancel".into(),
                    task_id: task.id.clone(),
                    reason: None,
                }))
            }
            Ok(_) => panic!("expected task admission"),
            Err(error) => {
                assert_eq!(error.code, "capacity-exceeded");
                assert_eq!(
                    f.store.execute_task(&key, &request).unwrap_err().code,
                    "capacity-exceeded"
                );
                None
            }
        };
        match accepted {
            Err(Error::Capacity) => {
                assert!(!db.device_name_taken("installed-connection").unwrap());
                assert!(matches!(
                    db.write(move |tx| device.admit(tx, true)).await,
                    Err(Error::Capacity)
                ));
            }
            Err(error) => panic!("unexpected offer error {error:?}"),
            Ok(done) => {
                let h = done.value;
                let op = h.op();
                let (_, attempt) = db
                    .write(move |tx| {
                        tx.begin_effect_kept(
                            &h,
                            durable::EffectIntent {
                                provider: durable::Provider::DeviceSignal,
                                provider_ref: None,
                            },
                        )
                    })
                    .await
                    .unwrap()
                    .value;
                db.write(move |tx| {
                    let row = tx.close_operation(
                        op,
                        durable::OperationState::Committing,
                        2,
                        durable::Close::Unknown,
                    )?;
                    tx.record_device_registration(&row, 1)?;
                    tx.append_transition_journal(&[device.event(op, "unknown", 3)])?;
                    tx.lose_effect_outcome(attempt)?;
                    Ok(())
                })
                .await
                .unwrap();
            }
        }
        let settled = audit(&f);
        assert_eq!(settled.2, 2 * deliveries);
        drop(db);
        let f = f.restart();
        assert_eq!(audit(&f), settled);
        if let Some(cancel) = cancel {
            let outcome = f.store.execute_task(&key, &cancel).unwrap();
            assert!(matches!(&outcome, TaskOutcome::Record(t) if t.state == TaskState::Cancelled));
            let terminal = audit(&f);
            assert_eq!((terminal.0, terminal.1), (settled.0, settled.1));
            assert_eq!(terminal.3, 2);
            assert_eq!(f.store.execute_task(&key, &cancel).unwrap(), outcome);
            let f = f.restart();
            assert_eq!(f.store.execute_task(&key, &cancel).unwrap(), outcome);
            assert_eq!(audit(&f), terminal);
        }
    }
}
