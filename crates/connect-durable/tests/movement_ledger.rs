//! One installed native move. A fallback to the ordinary writer fails the test.
mod common;
#[path = "support/reserved.rs"]
mod reserved;
use common::*;
use connect_durable::{session_journal::Phase, *};
use std::sync::Arc;
#[path = "support/movement_fixture.rs"]
mod movement_fixture;
use movement_fixture::*;

#[tokio::test]
async fn live_lookup_does_not_queue_or_expose_uncommitted_movement() {
    use movement_ledger::SessionLookup;
    use std::time::Duration;
    let path = db("movement-live-lookup");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let (ready, staged) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::sync_channel(1);
    let pending = d
        .try_write(move |tx| {
            let _ = accepted(admit(tx, fx)?);
            ready.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            Err::<(), _>(Error::Invalid("refused staged admission"))
        })
        .unwrap();
    staged.await.unwrap();
    assert!(matches!(
        d.committed_session_operation(fx.owner, b"move").unwrap(),
        SessionLookup::Absent
    ));
    release.send(()).unwrap();
    assert!(matches!(
        pending.wait().await,
        Err(Error::Invalid("refused staged admission"))
    ));
    assert!(matches!(
        d.committed_session_operation(fx.owner, b"move").unwrap(),
        SessionLookup::Absent
    ));
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    assert!(
        matches!(d.committed_session_operation(fx.owner, b"move").unwrap(),
        SessionLookup::Found {row, pending_setup: false, withdrawn_cut: false} if row.state == OperationState::Accepted)
    );
    prepare(&d, &h).await;
    let (h, k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    assert!(
        matches!(d.committed_session_operation(fx.owner, b"move").unwrap(),
        SessionLookup::Found {row, ..} if row.state == OperationState::Committing)
    );
    let done = d.write(move |tx| finish(tx, &h, k, 9)).await.unwrap().value;
    let verify = |writer: &Durable| {
        assert!(
            matches!(writer.committed_session_operation(fx.owner, b"move").unwrap(),
            SessionLookup::Found {row, pending_setup: false, withdrawn_cut: false} if row == done)
        );
        assert!(matches!(
            writer
                .committed_session_operation(fx.owner, b"another")
                .unwrap(),
            SessionLookup::Absent
        ));
    };
    verify(&d);
    d.close();
    let reopened = installed(&path);
    verify(&reopened);
    reopened.close();
}

#[tokio::test]
async fn one_move_is_one_admission_one_attempt_and_one_addressed_settlement() {
    let path = db("move");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let accept = d.write(move |tx| admit(tx, fx)).await.unwrap();
    let h = accepted(accept.value);
    reserved::reject_foreign_followups(&d, base, session_journal::SUBJECT_MOVEMENT).await;
    let setup_steps = prepare(&d, &h).await;
    let begin = d.write(move |tx| issue(tx, &h)).await.unwrap();
    let (h, k) = begin.value;
    let done = d.write(move |tx| finish(tx, &h, k, 9)).await.unwrap();
    println!(
        "one native move including {setup_steps} private setup VM steps plus {:?} {:?} {:?}",
        accept.cost, begin.cost, done.cost
    );
    assert_eq!(
        [accept.cost, begin.cost, done.cost].map(|c| c.data_statements()),
        [1, 1, 2]
    );
    for table in [
        "durable_operations",
        "durable_external_effects",
        "durable_operation_outcomes",
    ] {
        assert_eq!(count(&path, table), 0);
    }
    assert_eq!(count(&path, "durable_journal_deliveries"), 1);
    d.close();
    let d = installed(&path);
    let op = done.value.op;
    assert_eq!(d.wait_outcome(op).await.unwrap(), done.value);
    let read = d
        .read(move |r| {
            Ok((
                r.operation(fx.owner, b"move")?,
                r.operation_by_key(op)?,
                r.effect(k)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(read.cost.data_statements(), 0);
    assert_eq!(read.value.0, Some(done.value.clone()));
    assert_eq!(read.value.1, read.value.0);
    assert_eq!(read.value.2.unwrap().state, EffectState::Confirmed);
    let replay = d.write(move |tx| admit(tx, fx)).await.unwrap();
    assert_eq!(replay.cost.data_statements(), 0);
    assert!(matches!(replay.value,Accept::Replay(row) if row==done.value));
    let facts = d
        .read(move |r| r.session_recovery(base, 10))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 9);
    assert_eq!(
        facts[8].fact.phase,
        Phase::Settlement {
            original_seq: base + 1,
            attempt_seq: base + 8,
            terminal: true
        }
    );
    assert_eq!(facts[8].fact.deliveries[0].membership_epoch, Some(9));
    assert_eq!(facts[8].fact.deliveries[0].recipient_k, fx.owner.get());
    d.close();
    let c = rusqlite::Connection::open(&path).unwrap();
    c.execute(
        "UPDATE durable_journal_deliveries SET membership_epoch=10",
        [],
    )
    .unwrap();
    assert!(Durable::open(&path, config()).is_err());
}

#[tokio::test]
async fn webrtc_video_cut_replays_the_reserved_streams_and_one_session_settlement() {
    let path = db("webrtc-video-cut");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let (reservation_id, nonce) = d
        .ids()
        .video_identifiers(fx.owner, b"move", &DIGEST)
        .unwrap();
    let mut scope = source();
    let Some(OperationAuthority::Replacement(authority)) = scope.authority.as_mut() else {
        panic!("replacement fixture")
    };
    authority.transport = Some(ReplacementTransport::Webrtc);
    authority.video = Some(Arc::new(VideoReservation {
        reservation_id,
        nonce,
        previous_publication: "camera".into(),
        previous_receiver: "camera".into(),
        preview_stream_id: "private-A".into(),
        public_stream_id: "public-B".into(),
        precut_bridge: true,
    }));
    let original = scope.clone();
    let admission = d
        .write(move |tx| {
            tx.accept_with_source(
                AcceptIntent {
                    session: None,
                    journal: Some(37),
                    ..intent(fx, b"move")
                },
                Some(&original),
            )
        })
        .await
        .unwrap();
    let h = Arc::new(accepted(admission.value));
    let early = h.clone();
    assert!(d.write(move |tx| issue(tx, &early)).await.is_err());
    prepare(&d, &h).await;
    let attempt = d.write(move |tx| issue(tx, &h)).await.unwrap();
    let (h, k) = attempt.value;
    let done = d.write(move |tx| finish(tx, &h, k, 9)).await.unwrap();
    assert_eq!(
        [admission.cost, attempt.cost, done.cost].map(|c| c.data_statements()),
        [1, 1, 2]
    );
    d.close();
    for table in [
        "durable_operations",
        "durable_operation_outcomes",
        "durable_external_effects",
    ] {
        assert_eq!(count(&path, table), 0);
    }
    let d = installed(&path);
    let expected = done.value;
    let read = d
        .read(move |r| {
            let sid = movement_ledger::session_address(fx.owner.tenant().get(), 37, "call");
            let rows = r.session_observations(fx.owner.tenant().get(), 37, sid, 0, 32)?;
            assert_eq!(rows.len(), 1);
            assert_eq!(r.verify_movement(&rows[0])?, &scope);
            Ok(r.operation(fx.owner, b"move")?)
        })
        .await
        .unwrap();
    assert_eq!(read.value, Some(expected));
    d.close();
}

#[tokio::test]
async fn group_denial_and_wrong_recipient_epoch_restore_the_original_attempt() {
    let path = db("move-denied");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    assert!(d
        .write(move |tx| {
            let h = accepted(admit(tx, fx)?);
            tx.guard_accept_commit(&h, || false)
        })
        .await
        .is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base);
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    prepare(&d, &h).await;
    let (h, k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let h = Arc::new(h);
    let stale = h.clone();
    assert!(d.write(move |tx| finish(tx, &stale, k, 3)).await.is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base + 8);
    assert_eq!(
        d.read(move |r| r.effect(k))
            .await
            .unwrap()
            .value
            .unwrap()
            .state,
        EffectState::Submitting
    );
    let superseded = h.clone();
    let (h, k) = d
        .write(move |tx| {
            tx.settle_effect(k, Settlement::Failed, None)?;
            issue(tx, &h)
        })
        .await
        .unwrap()
        .value;
    assert!(d
        .write(move |tx| tx.finish_kept(&superseded, Outcome::Succeeded(Some(b"wrong"))))
        .await
        .is_err());
    d.write(move |tx| finish(tx, &h, k, 9)).await.unwrap();
    d.close();
    let d = installed(&path);
    assert_eq!(d.counters().live_operations, 1);
    let facts = d
        .read(move |r| r.session_recovery(base, 11))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 11);
    assert_eq!(
        facts[8].fact.phase,
        Phase::Settlement {
            original_seq: base + 1,
            attempt_seq: base + 8,
            terminal: false
        }
    );
    assert_eq!(
        facts[10].fact.phase,
        Phase::Settlement {
            original_seq: base + 1,
            attempt_seq: base + 10,
            terminal: true
        }
    );
}

#[tokio::test]
async fn restart_after_issue_records_uncertainty_without_resubmission() {
    let path = db("move-recover");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    prepare(&d, &h).await;
    let (h, k) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let op = h.op();
    d.close();
    let d = installed(&path);
    let pending = d
        .read(move |r| Ok((r.unfinished_operations()?, r.unfinished_effects()?)))
        .await
        .unwrap();
    assert_eq!(pending.cost.data_statements(), 0);
    assert_eq!(pending.value.0.len(), 1);
    assert_eq!(pending.value.0[0].op, op);
    assert_eq!(pending.value.1.len(), 1);
    assert_eq!(pending.value.1[0].effect, k);
    d.write(move |tx| {
        let e = tx.reads().effect(k)?.unwrap();
        let row = tx.close_operation(op, OperationState::Committing, 2, Close::Unknown)?;
        tx.append_transition_journal(&[delivery(&row, "unknown")])?;
        tx.close_effect_unknown(k, e.owner_epoch)?;
        Ok(())
    })
    .await
    .unwrap();
    d.close();
    let d = installed(&path);
    assert!(
        matches!(d.write(move|tx|admit(tx,fx)).await.unwrap().value,Accept::Replay(row) if row.state==OperationState::Unknown)
    );
    assert_eq!(
        d.read(move |r| r.unfinished_effects()).await.unwrap().value[0].state,
        EffectState::Unknown
    );
    assert_eq!(count(&path, "durable_journal_facts"), base + 9);
}

#[tokio::test]
async fn setup_requires_matching_generation_binding_and_a_committed_ticket() {
    let path = db("setup");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    let key = Arc::new(d.ids().encode(h.op()));
    let id = key.clone();
    assert!(d
        .write(move |tx| tx.begin_setup(&id, 1, setup(Step::Allocate)))
        .await
        .is_err());
    let id = key.clone();
    assert!(d
        .write(move |tx| {
            let pending = tx.begin_setup(&id, 1, setup(Step::Prepare))?;
            tx.confirm_setup(pending)
        })
        .await
        .is_err());
    let id = key.clone();
    assert!(d
        .write(move |tx| {
            let pending = tx.begin_setup(&id, 1, setup(Step::Prepare))?;
            tx.guard_setup_commit(&pending, || false)?;
            Ok(pending)
        })
        .await
        .is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base + 1);
    for step in [Step::Prepare, Step::Allocate] {
        let id = key.clone();
        let ticket = d
            .write(move |tx| tx.begin_setup(&id, 1, setup(step)))
            .await
            .unwrap()
            .value;
        d.write(move |tx| tx.confirm_setup(ticket)).await.unwrap();
    }
    for bad in [
        Setup {
            generation: 8,
            ..setup(Step::Start)
        },
        Setup {
            binding: Some(99),
            ..setup(Step::Start)
        },
        Setup {
            target: "other".into(),
            ..setup(Step::Start)
        },
        setup(Step::Allocate),
    ] {
        let id = key.clone();
        assert!(d
            .write(move |tx| tx.begin_setup(&id, 1, bad))
            .await
            .is_err());
    }
    assert!(d.write(move |tx| issue(tx, &h)).await.is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base + 5);
}

#[tokio::test]
async fn a_crash_during_private_setup_cannot_mean_interrupted_or_authorize_another_dispatch() {
    let path = db("setup-crash");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    let key = d.ids().encode(h.op());
    let ticket = d
        .write(move |tx| tx.begin_setup(&key, 1, setup(Step::Prepare)))
        .await
        .unwrap()
        .value;
    d.close();
    let d = installed(&path);
    assert!(d.write(move |tx| tx.confirm_setup(ticket)).await.is_err());
    let op = h.op();
    d.write(move |tx| {
        assert!(tx.reads().movement_setup_pending(op));
        let row = tx.close_operation(op, OperationState::Accepted, 1, Close::Unknown)?;
        tx.append_transition_journal(&[delivery(&row, "unknown")])
    })
    .await
    .unwrap();
    d.close();
    let d = installed(&path);
    let key = d.ids().encode(op);
    assert!(d
        .write(move |tx| tx.begin_setup(&key, 1, setup(Step::Prepare)))
        .await
        .is_err());
    assert_eq!(
        d.wait_outcome(op).await.unwrap().state,
        OperationState::Unknown
    );
    let page = d
        .read(move |r| r.session_recovery(base, 8))
        .await
        .unwrap()
        .value;
    assert_eq!(page.len(), 3);
    assert_eq!(
        page[2].fact.phase,
        Phase::Unknown {
            original_seq: base + 1,
            attempt_seq: base + 2
        }
    );
}

#[tokio::test]
async fn changed_record_or_duplicate_delivery_cannot_authorize_publication() {
    let path = db("move-record");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    let op = h.op();
    for duplicate in [false, true] {
        assert!(d
            .write(move |tx| {
                let row = tx.close_operation(op, OperationState::Accepted, 1, Close::Expired)?;
                let mut p = delivery(&row, "failed");
                if duplicate {
                    tx.append_transition_journal(&[p.clone(), p])?;
                } else {
                    let other = IdCodec::new(&[23; 32])?.encode(op);
                    let mut data: serde_json::Value = serde_json::from_str(&p.data_json).unwrap();
                    data["record_id"] = other.clone().into();
                    p.data_json = data.to_string();
                    p.event_id = format!("rt-{other}-2-0");
                    tx.append_transition_journal(&[p])?;
                }
                Ok(())
            })
            .await
            .is_err());
    }
    assert_eq!(count(&path, "durable_journal_facts"), base + 1);
    assert_eq!(count(&path, "durable_journal_deliveries"), 0);
    assert_eq!(
        d.read(move |r| r.operation_by_key(op))
            .await
            .unwrap()
            .value
            .unwrap()
            .state,
        OperationState::Accepted
    );
}

#[tokio::test]
async fn interrupted_move_retains_one_original_and_requires_new_authority_and_setup() {
    let path = db("move-retry");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let stale = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
    let op = stale.op();
    prepare(&d, &stale).await;
    d.close();

    let d = installed(&path);
    let interrupt = move |tx: &mut Tx<'_>| {
        let row = tx.close_operation(op, OperationState::Accepted, 1, Close::Interrupted)?;
        tx.append_transition_journal(&[delivery(&row, "failed")])?;
        Ok(row)
    };
    // Fail inside the second SQL INSERT, after the sealed fact was written.
    // Neither the observation nor its delivery can outlive a rolled-back job.
    let connection = rusqlite::Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER refuse_interruption AFTER INSERT ON durable_journal_deliveries
         BEGIN SELECT RAISE(ABORT,'injected delivery failure'); END;",
        )
        .unwrap();
    assert!(matches!(d.write(interrupt).await, Err(Error::Storage)));
    connection
        .execute_batch("DROP TRIGGER refuse_interruption")
        .unwrap();
    drop(connection);
    assert_eq!(count(&path, "durable_journal_facts"), base + 7);
    assert_eq!(count(&path, "durable_journal_deliveries"), 0);
    assert_eq!(
        d.read(move |r| r.operation_by_key(op))
            .await
            .unwrap()
            .value
            .unwrap()
            .state,
        OperationState::Accepted
    );
    let interrupted = d.write(interrupt).await.unwrap();
    assert_eq!(interrupted.cost.data_statements(), 2);
    assert_eq!(interrupted.value.status(), Ok(Status::Interrupted));
    d.close();

    let d = installed(&path);
    let wrong = d
        .write(move |tx| {
            let mut different = source();
            different.expected_revision = Some(8);
            tx.accept_with_source(
                AcceptIntent {
                    session: None,
                    journal: Some(37),
                    ..intent(fx, b"move")
                },
                Some(&different),
            )
        })
        .await;
    assert!(matches!(wrong, Err(Error::Conflict(_))));
    let denied = d
        .write(move |tx| {
            let h = accepted(admit(tx, fx)?);
            tx.guard_accept_commit(&h, || false)
        })
        .await;
    assert!(matches!(denied, Err(Error::Forbidden(_))));
    assert_eq!(count(&path, "durable_journal_facts"), base + 8);
    assert_eq!(
        d.read(move |r| r.operation_by_key(op)).await.unwrap().value,
        Some(interrupted.value)
    );
    let retry = d
        .write(move |tx| {
            let h = accepted(admit(tx, fx)?);
            tx.guard_accept_commit(&h, || true)?;
            Ok(h)
        })
        .await
        .unwrap();
    assert_eq!(retry.cost.data_statements(), 1);
    let h = Arc::new(retry.value);
    assert_eq!((h.op(), h.revision()), (op, 3));
    assert_eq!(d.counters().live_operations, 1);
    // A delayed Prepare has the correct public ID and target. Running
    // it on the new writer must not let it borrow the latest admission.
    let record = d.ids().encode(op);
    let previous = stale.revision();
    assert!(matches!(
        d.write(move |tx| tx.begin_setup(&record, previous, setup(Step::Prepare)))
            .await,
        Err(Error::Conflict("superseded setup admission"))
    ));
    assert!(d.write(move |tx| issue(tx, &stale)).await.is_err());
    let unchecked = h.clone();
    assert!(d.write(move |tx| issue(tx, &unchecked)).await.is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base + 9);
    let evidence = d
        .read(move |r| r.session_recovery(base + 7, 4))
        .await
        .unwrap()
        .value;
    assert_eq!(evidence.len(), 2);
    for entry in &evidence {
        assert_eq!(
            entry.fact.phase,
            Phase::Observation {
                original_seq: base + 1
            }
        );
    }
    assert!(!movement_ledger::is_admission(&evidence[0]).unwrap());
    assert!(movement_ledger::is_admission(&evidence[1]).unwrap());
    assert_eq!(evidence[0].fact.deliveries.len(), 1);
    assert!(evidence[1].fact.deliveries.is_empty());

    prepare(&d, &h).await;
    let (issued, key) = d.write(move |tx| issue(tx, &h)).await.unwrap().value;
    let done = d
        .write(move |tx| finish(tx, &issued, key, 9))
        .await
        .unwrap()
        .value;
    assert_eq!((done.op, done.accepted_revision, done.revision), (op, 3, 5));
    d.close();

    let d = installed(&path);
    let replay = d.write(move |tx| admit(tx, fx)).await.unwrap();
    assert!(matches!(replay.value, Accept::Replay(row) if row == done));
    assert_eq!(replay.cost.data_statements(), 0);
    assert_eq!(d.counters().live_operations, 1);
    assert_eq!(count(&path, "durable_journal_facts"), base + 17);
    assert_eq!(count(&path, "durable_journal_deliveries"), 2);
    assert_eq!(count(&path, "durable_operations"), 0);
}

async fn through_allocation(d: &Durable, h: &Accepted) {
    let revision = h.revision();
    for step in [Step::Prepare, Step::Allocate] {
        let id = d.ids().encode(h.op());
        let ticket = d
            .write(move |tx| tx.begin_setup(&id, revision, setup(step)))
            .await
            .unwrap()
            .value;
        d.write(move |tx| tx.confirm_setup(ticket)).await.unwrap();
    }
}

async fn pending_start(d: &Durable, h: &Accepted) -> movement_ledger::Ticket {
    through_allocation(d, h).await;
    let id = d.ids().encode(h.op());
    let revision = h.revision();
    d.write(move |tx| tx.begin_setup(&id, revision, setup(Step::Start)))
        .await
        .unwrap()
        .value
}

/// A preparation that asked the media core for nothing has a known end: the
/// move ends as failed, and the ended preparation allows nothing more.
#[tokio::test]
async fn an_unstarted_preparation_ends_as_failed_and_an_unconfirmed_one_stays_unknown() {
    for unstarted in [true, false] {
        let path = db(&format!("unstarted-{unstarted}"));
        let d = installed(&path);
        let fx = fixture(&d).await;
        let h = Arc::new(accepted(
            d.write(move |tx| admit(tx, fx)).await.unwrap().value,
        ));
        let (op, revision) = (h.op(), h.revision());
        let id = d.ids().encode(op);
        let ticket = d
            .write(move |tx| tx.begin_setup(&id, revision, setup(Step::Prepare)))
            .await
            .unwrap()
            .value;
        if unstarted {
            d.write(move |tx| tx.record_unstarted_setup(ticket))
                .await
                .unwrap();
            // Without a new beginning there is nothing to allocate or switch.
            let id = d.ids().encode(op);
            assert!(d
                .write(move |tx| tx.begin_setup(&id, revision, setup(Step::Allocate)))
                .await
                .is_err());
            let stale = h.clone();
            assert!(d.write(move |tx| issue(tx, &stale)).await.is_err());
        }
        let pending = d.read(move |r| Ok(r.movement_setup_pending(op))).await;
        assert_eq!(pending.unwrap().value, !unstarted);
        let ended = d
            .write(move |tx| {
                let failed = Outcome::Failed {
                    code: FailureCode::Refused,
                    payload: None,
                };
                let row = tx.finish_kept(&h, failed)?;
                let state = if unstarted { "failed" } else { "unknown" };
                tx.append_transition_journal(&[delivery(&row, state)])?;
                Ok(row)
            })
            .await
            .unwrap()
            .value;
        let expected = if unstarted {
            Status::Failed(FailureCode::Refused)
        } else {
            Status::Unknown
        };
        assert_eq!(ended.status(), Ok(expected));
        d.close();
        // The same after the server starts again.
        let d = installed(&path);
        let kept = d.read(move |r| r.operation_by_key(op)).await.unwrap().value;
        assert_eq!(kept, Some(ended));
        d.close();
    }
}

/// Only the first step can end like this. Later ones have reached the core.
#[tokio::test]
async fn a_later_step_cannot_be_called_unstarted() {
    let d = installed(&db("unstarted-start"));
    let fx = fixture(&d).await;
    let h = Arc::new(accepted(
        d.write(move |tx| admit(tx, fx)).await.unwrap().value,
    ));
    let ticket = pending_start(&d, &h).await;
    assert!(d
        .write(move |tx| tx.record_unstarted_setup(ticket))
        .await
        .is_err());
    let op = h.op();
    let pending = d.read(move |r| Ok(r.movement_setup_pending(op))).await;
    assert!(pending.unwrap().value);
    d.close();
}

#[tokio::test]
async fn cancelled_start_cannot_authorize_a_cut_or_retry_even_if_final_delivery_is_lost() {
    let path = db("cancelled-start");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let h = Arc::new(accepted(
        d.write(move |tx| admit(tx, fx)).await.unwrap().value,
    ));
    let op = h.op();
    let ticket = pending_start(&d, &h).await;
    let id = d.ids().encode(op);
    let settled = d
        .write(move |tx| tx.record_cancelled_start(ticket, &id, 1))
        .await
        .unwrap();
    assert_eq!(settled.cost.data_statements(), 1);
    let page = d
        .read(move |r| r.session_recovery(base + 5, 3))
        .await
        .unwrap()
        .value;
    assert_eq!(page.len(), 2);
    assert_eq!(page[0].seq, base + 6);
    let fact = &page[1].fact;
    assert_eq!(
        fact.phase,
        Phase::Settlement {
            original_seq: base + 1,
            attempt_seq: page[0].seq,
            terminal: false,
        }
    );
    assert!(fact.deliveries.is_empty());
    assert!(movement_ledger::projection(&fact.body).unwrap().is_none());
    assert!(!movement_ledger::is_admission(&page[1]).unwrap());
    assert!(
        !d.read(move |r| Ok(r.movement_setup_pending(op)))
            .await
            .unwrap()
            .value
    );

    let stale = h.clone();
    assert!(d.write(move |tx| issue(tx, &stale)).await.is_err());
    let stale = h.clone();
    assert!(d
        .write(move |tx| tx.finish_kept(&stale, Outcome::Succeeded(Some(b"not-applied"))))
        .await
        .is_err());
    for step in [Step::Prepare, Step::Allocate, Step::Start] {
        let id = d.ids().encode(op);
        assert!(d
            .write(move |tx| tx.begin_setup(&id, 1, setup(step)))
            .await
            .is_err());
    }
    // A public finish is still owed. A missing delivery rolls back only that
    // finish and cannot make the already proven cancellation ambiguous.
    let stale = h.clone();
    assert!(matches!(
        d.write(move |tx| tx.finish_kept(&stale, Outcome::Cancelled(None)))
            .await,
        Err(Error::Invalid("missing movement delivery"))
    ));
    assert_eq!(count(&path, "durable_journal_facts"), base + 7);
    assert_eq!(count(&path, "durable_journal_deliveries"), 0);
    d.close();

    let d = installed(&path);
    let id = d.ids().encode(op);
    assert!(d.write(move |tx| issue(tx, &h)).await.is_err());
    assert!(d
        .write(move |tx| tx.begin_setup(&id, 1, setup(Step::Start)))
        .await
        .is_err());
    let terminal = d
        .write(move |tx| {
            assert!(!tx.reads().movement_setup_pending(op));
            let row = tx.close_operation(op, OperationState::Accepted, 1, Close::Interrupted)?;
            tx.append_transition_journal(&[delivery(&row, "failed")])?;
            Ok(row)
        })
        .await
        .unwrap();
    assert_eq!(
        terminal.value.status(),
        Ok(Status::Failed(FailureCode::Refused))
    );
    assert_eq!(
        terminal.value.outcome.as_deref(),
        Some(br#"{"problem":"target-lost"}"#.as_slice())
    );
    assert_eq!(terminal.cost.data_statements(), 2);
    d.close();

    let d = installed(&path);
    assert!(matches!(
        d.write(move |tx| admit(tx, fx)).await.unwrap().value,
        Accept::Replay(row) if row == terminal.value
    ));
    assert!(d
        .read(|r| r.unfinished_effects())
        .await
        .unwrap()
        .value
        .is_empty());
    assert_eq!(count(&path, "durable_journal_facts"), base + 8);
    assert_eq!(count(&path, "durable_journal_deliveries"), 1);
}

#[tokio::test]
async fn cancelled_start_and_terminal_cancel_commit_together_or_recover_unknown() {
    for rollback in [false, true] {
        let path = db("cancelled-start-batch");
        let d = installed(&path);
        let fx = fixture(&d).await;
        let base = fixture_tip(&d, fx).await;
        let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
        let op = h.op();
        let id = d.ids().encode(op);
        let ticket = pending_start(&d, &h).await;
        let external = rusqlite::Connection::open(&path).unwrap();
        if rollback {
            external
                .execute_batch(
                    "CREATE TRIGGER reject_cancel AFTER INSERT ON durable_journal_deliveries
                     BEGIN SELECT RAISE(ABORT,'refused delivery'); END;",
                )
                .unwrap();
        }
        let result = d
            .write(move |tx| {
                tx.record_cancelled_start(ticket, &id, 1)?;
                let row = tx.finish_kept(&h, Outcome::Cancelled(None))?;
                tx.append_transition_journal(&[delivery(&row, "cancelled")])
            })
            .await;
        if rollback {
            assert!(matches!(result, Err(Error::Storage)));
            external
                .execute_batch("DROP TRIGGER reject_cancel")
                .unwrap();
            assert_eq!(count(&path, "durable_journal_facts"), base + 6);
        } else {
            assert_eq!(result.unwrap().cost.data_statements(), 2);
        }
        drop(external);
        assert_eq!(
            d.read(move |r| Ok(r.movement_setup_pending(op)))
                .await
                .unwrap()
                .value,
            rollback
        );
        d.close();
        let d = installed(&path);
        if rollback {
            d.write(move |tx| {
                assert!(tx.reads().movement_setup_pending(op));
                let row = tx.close_operation(op, OperationState::Accepted, 1, Close::Unknown)?;
                tx.append_transition_journal(&[delivery(&row, "unknown")])
            })
            .await
            .unwrap();
        }
        let expected = if rollback {
            Status::Unknown
        } else {
            Status::Cancelled
        };
        assert_eq!(d.wait_outcome(op).await.unwrap().status(), Ok(expected));
        assert_eq!(count(&path, "durable_journal_deliveries"), 1);
    }
}

#[tokio::test]
async fn start_cancellation_rejects_uncommitted_wrong_step_mismatched_and_stale_tickets() {
    for step in [Step::Prepare, Step::Allocate, Step::Start] {
        let path = db("cancelled-start-scope");
        let d = installed(&path);
        let fx = fixture(&d).await;
        let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
        let op = h.op();
        if step == Step::Start {
            through_allocation(&d, &h).await;
        } else if step == Step::Allocate {
            let id = d.ids().encode(op);
            let first = d
                .write(move |tx| tx.begin_setup(&id, 1, setup(Step::Prepare)))
                .await
                .unwrap()
                .value;
            d.write(move |tx| tx.confirm_setup(first)).await.unwrap();
        }
        let id = d.ids().encode(op);
        assert!(d
            .write(move |tx| {
                let ticket = tx.begin_setup(&id, 1, setup(step))?;
                tx.record_cancelled_start(ticket, &id, 1)
            })
            .await
            .is_err());
        let id = d.ids().encode(op);
        let ticket = d
            .write(move |tx| tx.begin_setup(&id, 1, setup(step)))
            .await
            .unwrap()
            .value;
        let id = d.ids().encode(op);
        let d = if step == Step::Start {
            d.close();
            installed(&path)
        } else {
            d
        };
        assert!(d
            .write(move |tx| tx.record_cancelled_start(ticket, &id, 1))
            .await
            .is_err());
        assert!(
            d.read(move |r| Ok(r.movement_setup_pending(op)))
                .await
                .unwrap()
                .value
        );
    }
    for wrong_record in [false, true] {
        let path = db("cancelled-start-mismatch");
        let d = installed(&path);
        let fx = fixture(&d).await;
        let h = accepted(d.write(move |tx| admit(tx, fx)).await.unwrap().value);
        let ticket = pending_start(&d, &h).await;
        let op = h.op();
        let other = d
            .write(move |tx| {
                tx.accept_with_source(
                    AcceptIntent {
                        session: None,
                        journal: Some(37),
                        ..intent(fx, b"other")
                    },
                    Some(&source()),
                )
            })
            .await
            .unwrap()
            .value;
        let id = d.ids().encode(if wrong_record {
            accepted(other).op()
        } else {
            op
        });
        let revision = if wrong_record { 1 } else { 3 };
        assert!(matches!(
            d.write(move |tx| tx.record_cancelled_start(ticket, &id, revision))
                .await,
            Err(Error::Conflict("mismatched Start cancellation"))
        ));
        assert!(
            d.read(move |r| Ok(r.movement_setup_pending(op)))
                .await
                .unwrap()
                .value
        );
    }
}

#[tokio::test]
async fn movement_requires_a_provisioned_tenant_at_admission_and_recovery() {
    let path = db("movement-owner-tenant");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    let other = provisioned(&d, "other-tenant", "other-owner").await;
    let wrong = Fixture {
        owner: PrincipalKey::new(fx.tenant, other.get()),
        ..fx
    };
    assert!(d.write(move |tx| admit(tx, wrong)).await.is_err());
    assert_eq!(count(&path, "durable_journal_facts"), base);
    assert!(matches!(
        d.write(move |tx| admit(tx, fx)).await.unwrap().value,
        Accept::New(_)
    ));
    d.write(move |tx| tx.fault_misbind_principal(fx.owner, other.tenant()))
        .await
        .unwrap();
    d.close();
    assert!(Durable::open(&path, config()).is_err());
}

#[tokio::test]
async fn private_move_seals_its_parent_without_an_extra_write_or_a_replay_grant() {
    let path = db("private-move");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let claim = move |tx: &mut Tx<'_>, name: &'static str, transport| {
        let mut scope = source();
        let Some(OperationAuthority::Replacement(a)) = &mut scope.authority else {
            unreachable!()
        };
        a.private_consultation = Some(name.to_owned());
        a.transport = Some(transport);
        tx.accept_with_source(
            AcceptIntent {
                session: None,
                journal: Some(37),
                ..intent(fx, b"move")
            },
            Some(&scope),
        )
    };
    use ReplacementTransport::{Native, Webrtc};
    assert!(d
        .write(move |tx| claim(tx, "consult", Webrtc))
        .await
        .is_err());
    let accepted_move = d
        .write(move |tx| claim(tx, "consult", Native))
        .await
        .unwrap();
    assert_eq!(accepted_move.cost.data_statements(), 1);
    let original = accepted(accepted_move.value);
    let key = original.op();
    assert!(d.write(move |tx| admit(tx, fx)).await.is_err());
    assert!(d.write(move |tx| claim(tx, "other", Native)).await.is_err());
    d.close();
    let d = installed(&path);
    let recovered = d.read(move |r| r.operation_by_key(key)).await.unwrap();
    assert_eq!(recovered.cost.data_statements(), 0);
    let row = recovered.value.unwrap();
    assert_eq!(
        row.source
            .as_deref()
            .unwrap()
            .replacement()
            .unwrap()
            .private_consultation
            .as_deref(),
        Some("consult")
    );
    assert_ne!(row.state, OperationState::Succeeded);
    assert_eq!(count(&path, "durable_operations"), 0);
    d.close();
}

#[tokio::test]
async fn installed_movement_refuses_unrecoverable_scope_before_reserving_an_original() {
    let path = db("movement-scope");
    let d = installed(&path);
    let fx = fixture(&d).await;
    let base = fixture_tip(&d, fx).await;
    // Neither a generic private receipt nor a reserved Session key supplies
    // the signed replacement scope required by installed recovery.
    for session in [None, Some(fx.session)] {
        let rejected = d
            .write(move |tx| {
                tx.accept(AcceptIntent {
                    session,
                    journal: None,
                    ..intent(fx, b"move")
                })
            })
            .await;
        assert!(matches!(
            rejected,
            Err(Error::Invalid("missing movement scope"))
        ));
        assert_eq!(count(&path, "durable_operations"), 0);
        assert_eq!(count(&path, "durable_journal_facts"), base);
    }
    let mut no_issuer = source();
    no_issuer.authority = None;
    let mut no_transport = source();
    let Some(OperationAuthority::Replacement(scope)) = &mut no_transport.authority else {
        panic!("replacement fixture")
    };
    scope.transport = None;
    let mut no_base = source();
    no_base.expected_revision = None;
    let mut out_of_range = source();
    out_of_range.expected_revision = Some(9_007_199_254_740_992);
    for invalid in [
        None,
        Some(no_issuer),
        Some(no_transport),
        Some(no_base),
        Some(out_of_range),
    ] {
        let denied = d
            .write(move |tx| {
                tx.accept_with_source(
                    AcceptIntent {
                        session: None,
                        journal: Some(37),
                        ..intent(fx, b"move")
                    },
                    invalid.as_ref(),
                )
            })
            .await;
        assert!(matches!(denied, Err(Error::Invalid(_))));
        assert_eq!(count(&path, "durable_operations"), 0);
        assert_eq!(count(&path, "durable_journal_facts"), base);
    }
    let live = d.write(move |tx| admit(tx, fx)).await.unwrap();
    assert!(matches!(live.value, Accept::New(_)));
    assert_eq!(live.cost.data_statements(), 1);
    d.close();
}
