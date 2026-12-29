//! Lose a real in-memory acceptance reply repeatedly. The original owner
//! keeps the only acknowledgement and the same record until it is observed.
use super::*;
use std::sync::atomic::AtomicU32;

#[derive(Default)]
pub(super) struct PendingAck {
    hold: AtomicBool,
    calls: AtomicU32,
    ack: Mutex<Option<(AcceptRecord, AcceptedRef)>>,
}

impl PendingAck {
    pub(super) fn write(
        &self,
        memory: &MemorySink,
        record: &AcceptRecord,
        reservation: &Reservation,
    ) -> Result<Accept, DurableError> {
        if record.key.operation != "pending" {
            return memory.reserve(record, reservation);
        }
        self.calls.fetch_add(1, Ordering::AcqRel);
        let mut saved = self.ack.lock().unwrap();
        if let Some((first, _)) = saved.as_ref() {
            assert_eq!(first, record);
        } else {
            let Accept::New(accepted) = memory.reserve(record, reservation)? else {
                panic!("the owner lost its pending handle")
            };
            *saved = Some((record.clone(), accepted));
        }
        if self.hold.load(Ordering::Acquire) {
            Err(DurableError::Unknown)
        } else {
            Ok(Accept::New(saved.take().unwrap().1))
        }
    }
}

fn begin(r: &Rig, within: u64) -> ReplaceSubmit {
    let request = submit("pending", within);
    r.sink.pending.hold.store(true, Ordering::Release);
    r.replacer
        .submit(r.slot, &grant(), request.clone())
        .unwrap();
    request
}

// Advance one observed failure at a time. No clock or retry loop
// manufactures an acknowledgment for the outstanding original.
async fn held_attempts(r: &Rig, attempts: u32) {
    for expected in 1..=attempts {
        r.sink.refusal(&r.sink.reservation_failed).await;
        assert_eq!(r.sink.pending.calls.load(Ordering::Acquire), expected);
        if expected != attempts {
            r.sink.progress.signal_commit_for_test();
        }
    }
}

fn release_ack(r: &Rig) {
    r.sink.pending.hold.store(false, Ordering::Release);
    r.sink.progress.signal_commit_for_test();
}

fn check_fenced(r: &Rig) {
    assert!(!r.media.effects.lock().unwrap().iter().any(
        |effect| matches!(effect, Effect::Prepare { original, .. } if *original == o("pending"))
    ));
    assert!(r.media.cuts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn lost_ack_retries_only_the_same_intent_and_does_not_block_another_session() {
    let r = rig();
    let request = begin(&r, 60_000);
    let original = o("pending");
    held_attempts(&r, 6).await;
    let committed = r.replacer.stored(&request.key).unwrap().unwrap();
    assert_eq!(committed.state, DurableState::Accepted);
    for _ in 0..8 {
        assert_eq!(
            r.replacer.submit(r.slot, &grant(), request.clone()),
            Ok(ReplaceStatus::Accepted)
        );
    }
    let mut changed = request.clone();
    changed.digest.push('x');
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), changed),
        Err(ReplaceRefusal::Conflict)
    );
    assert_eq!(
        r.replacer.receipt_state_for_test(r.slot, &original),
        Some(ReceiptState::Accepted)
    );
    assert!(r.replacer.view(r.slot, &original).is_none());
    assert_eq!(r.sink.writes().accepts, 1);
    let mut other = grant();
    other.session.session = SessionId::new("other").unwrap();
    let slot = r
        .replacer
        .owner()
        .project_attach(
            other.session.clone(),
            c("second-laptop"),
            p("alice"),
            1,
            "cnv",
            1,
        )
        .unwrap();
    let mut second = submit("second", 60_000);
    second.old = c("second-laptop");
    second.new = c("second-target");
    second.session = "other".into();
    r.replacer.submit(slot, &other, second).unwrap();
    eventually("unrelated acceptance", || {
        r.replacer.status(slot, &o("second")) == ReplaceStatus::Preparing
    })
    .await;
    check_fenced(&r);
    release_ack(&r);
    let observed = r.replacer.accepted(r.slot, &original).await.unwrap();
    assert_eq!(observed.record_id, committed.accepted.record_id);
    prepared(&r, "pending").await;
    assert_eq!(r.sink.writes().accepts, 2);
    assert_eq!(r.media.effects.lock().unwrap().iter().filter(
        |effect| matches!(effect, Effect::Prepare { original, .. } if *original == o("pending"))
    ).count(),1);
    r.stop.cancel();
}

#[tokio::test]
async fn an_uncertain_reservation_settles_a_cancel_or_expiry_only_after_its_own_ack() {
    for cancel in [true, false] {
        let r = rig();
        let request = begin(&r, if cancel { 60_000 } else { 40 });
        let id = o("pending");
        held_attempts(&r, 5).await;
        let first = r.replacer.stored(&request.key).unwrap().unwrap();
        if cancel {
            // The public API cannot observe an accepted record while its
            // writer reply is missing. Exercise a real owner cancellation.
            r.replacer.owner().cancel(r.slot, &id).unwrap().unwrap();
        }
        let state = if cancel {
            ReceiptState::Cancelled
        } else {
            ReceiptState::Expired
        };
        eventually("owner withdraws before ack", || {
            r.replacer.receipt_state_for_test(r.slot, &id) == Some(state.clone())
        })
        .await;
        assert_eq!(r.sink.writes().finishes, 0);
        assert_eq!(
            r.replacer.stored(&request.key).unwrap().unwrap().state,
            DurableState::Accepted
        );
        assert_ne!(
            r.carriers.held(&capacity_tenant(KEYS.tenant).unwrap()),
            Units::default()
        );
        check_fenced(&r);
        release_ack(&r);
        eventually("deferred exact settlement", || {
            finished(&r, "pending").is_some()
        })
        .await;
        let final_record = finished(&r, "pending").unwrap();
        assert_eq!(final_record.accepted, first.accepted);
        assert_eq!(
            final_record.outcome,
            Some(if cancel {
                Finish::Cancelled
            } else {
                Finish::expired()
            })
        );
        assert_eq!(
            r.sink.writes(),
            Writes {
                accepts: 1,
                externals: 0,
                finishes: 1,
                journal_entries: 2
            }
        );
        assert_eq!(
            r.carriers.held(&capacity_tenant(KEYS.tenant).unwrap()),
            Units::default()
        );
        check_fenced(&r);
        r.stop.cancel();
    }
}

#[tokio::test]
async fn shutdown_joins_the_reservation_lane_without_inventing_a_reply() {
    let r = rig();
    let request = begin(&r, 60_000);
    held_attempts(&r, 5).await;
    let owner = r.replacer.owner();
    assert!(
        owner
            .shutdown_until(tokio::time::Instant::now() + Duration::from_secs(1))
            .await
    );
    let attempts = r.sink.pending.calls.load(Ordering::Acquire);
    release_ack(&r);
    assert_eq!(attempts, r.sink.pending.calls.load(Ordering::Acquire));
    assert_eq!(
        r.replacer.stored(&request.key).unwrap().unwrap().state,
        DurableState::Accepted
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            ..Writes::default()
        }
    );
    check_fenced(&r);
}
#[tokio::test]
async fn abandoning_reply_waiters_does_not_retain_one_sender_per_retry() {
    use std::future::{poll_fn, Future};
    use std::task::Poll;
    let r = rig();
    let request = begin(&r, 60_000);
    let id = o("pending");
    held_attempts(&r, 1).await;
    let receivers = || {
        r.carriers
            .lock()
            .get(&id)
            .unwrap()
            .accept_waiters
            .as_ref()
            .map(|s| s.receiver_count())
    };
    assert_eq!(receivers(), None);
    let other = r
        .replacer
        .owner()
        .open(SessionKey {
            tenant: TenantId::new("tnt").unwrap(),
            session: SessionId::new("foreign").unwrap(),
        })
        .unwrap();
    assert!(matches!(
        r.replacer.accepted(other, &id).await,
        Err(ReplaceRefusal::Stopped)
    ));
    assert_eq!(receivers(), None);
    assert!(matches!(
        r.replacer.accepted_status(r.slot, &id, "changed").await,
        Err(ReplaceRefusal::Conflict)
    ));
    assert_eq!(receivers(), None);
    for _ in 0..2_048 {
        let mut wait = Box::pin(r.replacer.accepted(r.slot, &id));
        assert!(poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx).is_pending())).await);
        assert_eq!(receivers(), Some(1));
        drop(wait);
        assert_eq!(receivers(), Some(0));
    }
    let (a, b, ()) = tokio::join!(
        r.replacer.accepted(r.slot, &id),
        r.replacer.accepted(r.slot, &id),
        async {
            eventually("two live waiters", || receivers() == Some(2)).await;
            release_ack(&r);
        }
    );
    let expected = r.replacer.stored(&request.key).unwrap().unwrap().accepted;
    assert_eq!(a.unwrap().record_id, expected.record_id);
    assert_eq!(b.unwrap().record_id, expected.record_id);
    assert_eq!(receivers(), None);
    assert_eq!(r.sink.writes().accepts, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn exact_retry_resumes_an_unanswered_intent_without_an_unrelated_commit() {
    let r = rig();
    let request = begin(&r, 60_000);
    held_attempts(&r, 1).await;
    let first = r.replacer.stored(&request.key).unwrap().unwrap();
    let mut changed = request.clone();
    changed.digest.push('x');
    assert_eq!(
        r.replacer.submit(r.slot, &grant(), changed),
        Err(ReplaceRefusal::Conflict)
    );
    assert_eq!(
        r.replacer.status(r.slot, &o("pending")),
        ReplaceStatus::Accepted
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::time::resume();
    assert_eq!(r.sink.pending.calls.load(Ordering::Acquire), 1);
    check_fenced(&r);
    r.sink.pending.hold.store(false, Ordering::Release);
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    let accepted = r.replacer.accepted(r.slot, &o("pending")).await.unwrap();
    assert_eq!(accepted.record_id, first.accepted.record_id);
    assert_eq!(r.sink.pending.calls.load(Ordering::Acquire), 2);
    assert_eq!(r.sink.writes().accepts, 1);
    r.stop.cancel();
}

#[tokio::test]
async fn command_replay_wakes_only_the_exact_pending_intent_and_withholds_its_reply() {
    let r = rig();
    let (request, command) = super::peer_resources::with_command("pending");
    let key = request.key.clone();
    r.sink.pending.hold.store(true, Ordering::Release);
    r.replacer.submit(r.slot, &grant(), request).unwrap();
    held_attempts(&r, 1).await;
    let first = r.replacer.stored(&key).unwrap().unwrap();
    let pending = |command| {
        assert!(matches!(
            r.replacer.command_replay(&key, command),
            Err(e) if e.code == "authority-busy"
        ));
    };
    let mut changed = command.clone();
    changed.expected_revision += 1;
    pending(&changed);
    super::ordering::next_session_barrier(&r).await;
    assert_eq!(r.sink.pending.calls.load(Ordering::Acquire), 1);
    check_fenced(&r);
    // With no other writer commit, the same signed/HTTP command can wake
    // the one parked job. This lookup still answers pending.
    r.sink.pending.hold.store(false, Ordering::Release);
    pending(&command);
    let accepted = r.replacer.accepted(r.slot, &o("pending")).await.unwrap();
    assert_eq!(accepted.record_id, first.accepted.record_id);
    assert_eq!(r.sink.pending.calls.load(Ordering::Acquire), 2);
    assert_eq!(r.sink.writes().accepts, 2); // one original and the barrier
    r.stop.cancel();
}

#[tokio::test]
async fn endpoint_withdrawal_while_reserving_settles_only_the_exact_late_acceptance() {
    let r = rig();
    let request = begin(&r, 60_000);
    let id = o("pending");
    held_attempts(&r, 1).await;
    let first = r.replacer.stored(&request.key).unwrap().unwrap();
    r.replacer
        .owner()
        .turn(r.slot, |s| {
            let effects = crate::session_runtime::replace::withdraw_target(s, &id, &request.new);
            assert_eq!(
                s.move_transition(&id),
                Some("ORCH-REPLACE/cancel-reserving-move.target-withdrawn")
            );
            assert!(s.is_fenced(&request.new));
            assert!(!s.is_fenced(&request.old));
            ((), effects)
        })
        .unwrap();
    assert_eq!(r.sink.writes().finishes, 0);
    release_ack(&r);
    eventually("target withdrawal finish", || {
        finished(&r, "pending").is_some()
    })
    .await;
    let terminal = finished(&r, "pending").unwrap();
    assert_eq!(terminal.accepted, first.accepted);
    assert_eq!(
        terminal.outcome,
        Some(Finish::Failed {
            problem: connect_media::replace::FinishProblem::CredentialRevoked
        })
    );
    assert_eq!(
        r.sink.writes(),
        Writes {
            accepts: 1,
            externals: 0,
            finishes: 1,
            journal_entries: 2
        }
    );
    check_fenced(&r);
    r.stop.cancel();
}
