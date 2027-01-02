use super::*;
use connect_session_runtime::membership::{PresenceState, RevocationCause};
use std::future::{poll_fn, Future};
use std::task::Poll;

fn withdrawal(id: &str) -> Original {
    Original {
        id: OriginalId::new(id).unwrap(),
        digest: format!("source-{id}"),
    }
}

fn active(rows: Vec<Member>) -> Arc<Directory> {
    Arc::new(
        Directory::new(
            TenantId::new("tenant").unwrap(),
            9,
            ConversationId::new("room").unwrap(),
            11,
            IdentityId::new("id1").unwrap(),
            3,
            rows,
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn the_last_job_can_withdraw_a_waiting_membership_before_the_only_fresh_check() {
    use std::sync::mpsc;
    use std::time::Duration;
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("group.sqlite"));
    let d = room();
    first(&w, &d).await;
    let checks = Arc::new(AtomicUsize::new(0));
    let live = Arc::new(AtomicBool::new(true));
    let seen = checks.clone();
    let current = live.clone();
    let (entered, running) = mpsc::channel();
    let (release, blocked) = mpsc::channel();
    let blocker = w
        .journal
        .try_write(move |_| {
            entered.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })
        .unwrap();
    running.recv_timeout(Duration::from_secs(5)).unwrap();
    // Queue one deterministic group. The shard is held when it starts.
    let (started, next) = mpsc::channel();
    let first_job = w
        .journal
        .try_write(move |_| {
            started.send(()).unwrap();
            Ok(())
        })
        .unwrap();
    let request = req("waiting", Some(0), accept());
    let mut result = Box::pin(w.execute(
        admission(&d, 2, false),
        request.clone(),
        move || {
            seen.fetch_add(1, Ordering::AcqRel);
            current.load(Ordering::Acquire)
        },
        |_, _| panic!("withdrawn grant published"),
    ));
    poll_fn(|cx| {
        assert!(result.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let last = w
        .journal
        .try_write(move |tx| {
            live.store(false, Ordering::Release);
            tx.provision_tenant("sibling")
        })
        .unwrap();
    w.runtime
        .read(slot(&w), |_| {
            release.send(()).unwrap();
            next.recv_timeout(Duration::from_secs(5)).unwrap();
        })
        .unwrap();
    blocker.wait().await.unwrap();
    assert!(matches!(result.await, Err(Refusal::Forbidden)));
    assert_eq!(checks.load(Ordering::Acquire), 1);
    assert!(matches!(first_job.wait().await, Err(Storage::Busy)));
    assert!(matches!(last.wait().await, Err(Storage::Busy)));
    assert!(w
        .journal
        .read(|r| r.tenant_by_id("sibling"))
        .await
        .unwrap()
        .value
        .is_none());
    assert!(w
        .journal
        .read(|r| r.session_original(9, 2, "waiting"))
        .await
        .unwrap()
        .value
        .is_none());
    assert_eq!(w.runtime.read_membership(slot(&w), |m| m.revision()), Ok(0));
    assert!(matches!(
        w.execute(admission(&d, 2, false), request, || true, |_, _| {})
            .await,
        Ok(Outcome::Applied {
            revision: 1,
            seq: 2,
            ..
        })
    ));
}

#[tokio::test]
async fn submitted_commit_then_two_withdrawals_keep_the_same_order_on_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("order.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    // Queue the real acceptance behind a sibling in the same group. Its
    // earlier receipt holds the worker after COMMIT and before the owner
    // can publish the acceptance to both the roster and the service view.
    let limit = std::time::Duration::from_secs(5);
    let (started, entered) = oneshot::channel();
    let (start, queued) = std::sync::mpsc::channel();
    let blocker = w
        .journal
        .try_write(move |_| {
            started.send(()).unwrap();
            queued.recv_timeout(limit).unwrap();
            Ok(())
        })
        .unwrap();
    entered.await.unwrap();
    let (committed, group) = oneshot::channel();
    let (publish, held) = std::sync::mpsc::channel();
    w.journal
        .try_write_observed(
            |_| Ok(()),
            move |done| {
                committed.send(done.map(|receipt| receipt.group)).unwrap();
                held.recv_timeout(limit).unwrap();
            },
        )
        .unwrap();
    let mut accepted = Box::pin(w.execute(
        admission(&d, 2, false),
        req("accepted-before-withdrawal", Some(0), accept()),
        || true,
        |_, _| {},
    ));
    poll_fn(|cx| {
        assert!(accepted.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    start.send(()).unwrap();
    blocker.wait().await.unwrap();
    assert_eq!(group.await.unwrap().unwrap(), 2);
    assert_eq!(w.views.session("call").unwrap().topology_revision, 0);
    let before = withdrawal("close-two");
    let after = withdrawal("close-three");
    let second = IdentityId::new("id2").unwrap();
    let third = IdentityId::new("id3").unwrap();
    let cause = RevocationCause::IdentityRevoked;
    let mut a = Box::pin(w.withdraw(&d, &before, &second, cause, 1_765_432_100_010, |_, _| {}));
    let mut b = Box::pin(w.withdraw(&d, &after, &third, cause, 1_765_432_100_011, |_, _| {}));
    // A single explicit interleaving. Both calls must fence synchronously
    // and wait on the still-held receipt. No timer drives this sequence.
    poll_fn(|cx| {
        assert!(a.as_mut().poll(cx).is_pending());
        assert!(b.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    assert_eq!(
        w.runtime.read_membership(slot(&w), |m| m.revision()),
        Err(Refusal::Unavailable)
    );
    publish.send(()).unwrap();
    assert!(matches!(
        accepted.await.unwrap(),
        Outcome::Applied {
            seq: 2,
            revision: 1,
            ..
        }
    ));
    assert_eq!(w.views.session("call").unwrap().topology_revision, 1);
    let pid = ParticipantId::new("pid2").unwrap();
    assert!(w
        .runtime
        .read(slot(&w), |s| s.permit_of(&pid))
        .unwrap()
        .is_none());
    let (a, b) = tokio::join!(a, b);
    a.unwrap();
    b.unwrap();
    assert_eq!(
        w.runtime
            .read_membership(slot(&w), |m| m.revision())
            .unwrap(),
        3
    );
    let order = w
        .journal
        .read(|r| r.session_subject(9, SUBJECT_SESSION, 101, 0, 64))
        .await
        .unwrap()
        .value
        .into_iter()
        .map(|entry| {
            let fact = entry.fact;
            (fact.revision.unwrap(), fact.actor_k, fact.occurred_ms)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        order,
        vec![
            (0, 1, 1_765_432_100_000),
            (1, 2, 1_765_432_100_000),
            (2, 2, 1_765_432_100_010),
            (3, 3, 1_765_432_100_011),
        ]
    );
    assert_eq!(w.views.session("call").unwrap().topology_revision, 3);
    drop(w);
    let reopened = writer(&path);
    let d = active(vec![member(1), member(4)]);
    let slot = reopened
        .recover(d, SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert_eq!(reopened.views.session("call").unwrap().topology_revision, 3);
    assert_eq!(
        reopened
            .runtime
            .read_membership(slot, |m| m.revision())
            .unwrap(),
        3
    );
}

#[tokio::test]
async fn a_later_appearance_requires_a_verified_closure_during_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("epochs.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 3, false),
        req("three", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let newer = || {
        let mut rows: Vec<_> = (1..=4).map(member).collect();
        rows[1].epoch = 2;
        active(rows)
    };
    let sid = SessionId::new("call").unwrap();
    let mut next = writer_for_same_journal(&w);
    assert_eq!(
        next.recover(newer(), sid.clone(), 101, || true).await,
        Err(Refusal::StaleEpoch)
    );
    w.withdraw(
        &d,
        &withdrawal("close-old"),
        &IdentityId::new("id2").unwrap(),
        RevocationCause::IdentityRevoked,
        1_765_432_100_020,
        |_, _| {},
    )
    .await
    .unwrap();
    drop(w);
    let current = newer();
    next.recover(current.clone(), sid.clone(), 101, || true)
        .await
        .unwrap();
    next.execute(
        admission(&current, 1, false),
        req("welcome", Some(2), invite(&["pid2"])),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    drop(next);
    next = writer(&path);
    let slot = next.recover(newer(), sid, 101, || true).await.unwrap();
    let pid = ParticipantId::new("pid2").unwrap();
    assert_eq!(
        next.runtime
            .read_membership(slot, |m| {
                let member = m.presence(&pid).unwrap();
                (member.epoch, member.state)
            })
            .unwrap(),
        (2, PresenceState::Invited)
    );
}

fn writer_for_same_journal(w: &Writer) -> Writer {
    Writer {
        catalog: Default::default(),
        delivery: Default::default(),
        views: Default::default(),
        host: Default::default(),
        bindings: Default::default(),
        runtime: Arc::new(Runtime::new(1, 8)),
        journal: w.journal.clone(),
        gate: w.gate.clone(),
        limits: w.limits,
        clock: Instant::now(),
    }
}

#[tokio::test]
async fn discovered_address_rehydrates_on_first_command_and_never_opens_a_second_roster() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("discovery.sqlite");
    let w = writer(&path);
    first(&w, &room()).await;
    drop(w);
    let mut w = writer(&path);
    w.catalog = Arc::new(Catalog::load(&w.journal).await.unwrap());
    let d = room();
    let mut foreign = admission(&d, 1, true);
    foreign.session_k = 404;
    assert!(matches!(
        w.execute(
            foreign,
            req("alias", None, invite(&["id2"])),
            || true,
            |_, _| panic!()
        )
        .await,
        Err(Refusal::WrongScope)
    ));
    let checked = Arc::new(AtomicUsize::new(0));
    let counter = checked.clone();
    let result = w
        .execute(
            admission(&d, 2, false),
            req("join", Some(0), accept()),
            move || counter.fetch_add(1, Ordering::AcqRel) == 0,
            |_, _| {},
        )
        .await
        .unwrap();
    assert!(matches!(
        result,
        Outcome::Applied {
            revision: 1,
            seq: 2,
            ..
        }
    ));
    assert_eq!(checked.load(Ordering::Acquire), 1);
    let first = req("create", None, invite(&["id2", "pid3", "pid4"]));
    assert!(matches!(
        w.execute(admission(&d, 1, true), first, || true, |_, _| panic!())
            .await,
        Ok(Outcome::Replay { revision: 0 })
    ));
}

#[tokio::test]
async fn a_numeric_session_key_cannot_be_reused_by_another_public_name_even_across_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("alias.sqlite");
    let mut w = writer(&path);
    let d = room();
    first(&w, &d).await;
    for cold in [false, true] {
        if cold {
            drop(w);
            w = writer(&path);
            w.catalog = Arc::new(Catalog::load(&w.journal).await.unwrap());
        }
        let mut alias = req("alias", None, invite(&["id3"]));
        alias.session_id = "second".into();
        assert!(matches!(
            w.execute(admission(&d, 1, true), alias, || true, |_, _| panic!())
                .await,
            Err(Refusal::WrongScope)
        ));
        assert_eq!(
            w.journal
                .read(|r| r.session_recovery(0, 64))
                .await
                .unwrap()
                .value
                .len(),
            1
        );
    }
}

#[tokio::test]
async fn failed_withdrawal_cannot_be_followed_by_a_higher_journal_revision() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("withdrawal-gap.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    // An invalid durable timestamp rejects the first withdrawal after staging.
    for (identity, at) in [("id2", 0), ("id3", 1_765_432_100_030)] {
        let result = w
            .withdraw(
                &d,
                &withdrawal(identity),
                &IdentityId::new(identity).unwrap(),
                RevocationCause::IdentityRevoked,
                at,
                |_, _| {},
            )
            .await;
        assert_eq!(result, Err(Refusal::Unavailable));
        assert_eq!(
            w.runtime.read_membership(slot(&w), |m| m.revision()),
            Err(Refusal::Unavailable)
        );
    }
    let entries = w
        .journal
        .read(|r| r.session_subject(9, SUBJECT_SESSION, 101, 0, 64))
        .await
        .unwrap()
        .value;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].fact.revision, Some(0));
    assert!(w
        .runtime
        .read_membership(slot(&w), |m| m.revision())
        .is_err());
}

#[tokio::test]
async fn voluntary_leave_releases_the_epoch_before_a_newer_invitation_on_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("leave-reopen.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    for request in [
        req("accept", Some(0), accept()),
        req(
            "leave",
            Some(1),
            Action::Leave {
                participant_id: "pid2".into(),
            },
        ),
    ] {
        w.execute(admission(&d, 2, false), request, || true, |_, _| {})
            .await
            .unwrap();
    }
    drop(w);
    let fresh = || {
        let mut newer = member(2);
        newer.epoch = 2;
        active(vec![member(1), newer, member(3), member(4)])
    };
    let sid = SessionId::new("call").unwrap();
    let w = writer(&path);
    let current = fresh();
    w.recover(current.clone(), sid.clone(), 101, || true)
        .await
        .unwrap();
    w.execute(
        admission(&current, 1, false),
        req("again", Some(2), invite(&["pid2"])),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    drop(w);
    let w = writer(&path);
    let restored = w.recover(fresh(), sid, 101, || true).await.unwrap();
    let pid = ParticipantId::new("pid2").unwrap();
    assert_eq!(
        w.runtime.read_membership(restored, |m| (
            m.revision(),
            m.presence(&pid).unwrap().epoch
        )),
        Ok((3, 2))
    );
}

#[tokio::test]
async fn an_evicted_terminal_roster_recovers_instead_of_opening_a_second_time() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("eviction.sqlite"));
    let d = room();
    let opening = req("first", None, invite(&["id2"]));
    w.execute(admission(&d, 1, true), opening.clone(), || true, |_, _| {})
        .await
        .unwrap();
    assert!(w.runtime.close(slot(&w)).is_err());
    w.execute(
        admission(&d, 2, false),
        req(
            "busy",
            Some(0),
            Action::Reject {
                reason_code: 486,
                reason: "busy".into(),
            },
        ),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    w.runtime.close(slot(&w)).unwrap();
    assert!(matches!(
        w.execute(admission(&d, 1, true), opening, || true, |_, _| panic!())
            .await,
        Ok(Outcome::Replay { revision: 0 })
    ));
    assert_eq!(w.runtime.read_membership(slot(&w), |m| m.revision()), Ok(1));
    assert_eq!(
        w.journal
            .read(|r| r.session_recovery(0, 64))
            .await
            .unwrap()
            .value
            .len(),
        2
    );
}

#[tokio::test]
async fn a_gate_refusal_does_not_allocate_and_an_empty_route_does_not_replace_a_cold_roster() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("gate.sqlite");
    let mut w = writer(&path);
    let d = room();
    let opening = req("open", None, invite(&["id2"]));
    w.gate = Arc::new(|_, _| Err(Refusal::Ended));
    assert!(matches!(
        w.execute(
            admission(&d, 1, true),
            opening.clone(),
            || true,
            |_, _| panic!()
        )
        .await,
        Err(Refusal::Ended)
    ));
    w.gate = Arc::new(|_, open| open());
    w.execute(admission(&d, 1, true), opening, || true, |_, _| {})
        .await
        .unwrap();
    drop(w);
    let mut w = writer(&path);
    w.catalog = Arc::new(Catalog::load(&w.journal).await.unwrap());
    w.runtime
        .open(SessionKey {
            tenant: d.tenant.clone(),
            session: SessionId::new("call").unwrap(),
        })
        .unwrap();
    let different = req("new", None, invite(&["id3"]));
    assert!(matches!(
        w.execute(admission(&d, 1, true), different, || true, |_, _| panic!())
            .await,
        Err(Refusal::WrongScope)
    ));
    assert_eq!(
        w.journal
            .read(|r| r.session_recovery(0, 64))
            .await
            .unwrap()
            .value
            .len(),
        1
    );
}

#[tokio::test]
async fn failed_publication_fences_an_invitation_waiter_and_its_only_commit_check() {
    for at_commit in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("fenced.sqlite"));
        let d = room();
        first(&w, &d).await;
        let a = admission(&d, 2, false);
        let request = req("waiting", Some(0), accept());
        let turn = w.views.invitation_turn(&a, &request).unwrap().unwrap();
        let held = turn.lock_owned().await;
        let checks = Arc::new(AtomicUsize::new(0));
        let seen = checks.clone();
        let dir = d.clone();
        let mut waiting = Box::pin(w.execute(
            a,
            request,
            move || {
                seen.fetch_add(1, Ordering::AcqRel);
                if at_commit {
                    dir.propagation_failed.store(true, Ordering::Release);
                }
                true
            },
            |_, _| panic!("published against a failed directory"),
        ));
        poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        if !at_commit {
            d.propagation_failed.store(true, Ordering::Release);
        }
        drop(held);
        let refusal = waiting.await.unwrap_err();
        if at_commit {
            assert_eq!(refusal, Refusal::Forbidden);
            assert_eq!(checks.load(Ordering::Acquire), 1);
        } else {
            assert_eq!(refusal, Refusal::Unavailable);
            assert_eq!(checks.load(Ordering::Acquire), 0);
        }
        assert_eq!(w.runtime.read_membership(slot(&w), |m| m.revision()), Ok(0));
        assert!(w.views.operation("id2", "waiting").is_none());
        assert!(w
            .journal
            .read(|r| r.session_original(9, 2, "waiting"))
            .await
            .unwrap()
            .value
            .is_none());
    }
}

#[tokio::test]
async fn competing_invitation_decisions_observe_commit_or_rollback_before_staging() {
    for cancel_first in [false, true] {
        for rollback in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let w = writer(&tmp.path().join("decisions.sqlite"));
            let d = room();
            first(&w, &d).await;
            let (entered, running) = oneshot::channel();
            let (release, parked) = std::sync::mpsc::channel();
            let blocker = w
                .journal
                .try_write(move |_| {
                    entered.send(()).unwrap();
                    parked
                        .recv_timeout(std::time::Duration::from_secs(5))
                        .unwrap();
                    Ok(())
                })
                .unwrap();
            running.await.unwrap();
            let yes = (2, req("accept", Some(0), accept()));
            let cancel = (
                1,
                req(
                    "cancel",
                    Some(0),
                    Action::Cancel {
                        reason_code: 487,
                        reason: "withdrawn".into(),
                    },
                ),
            );
            let (a, b) = if cancel_first {
                (cancel, yes)
            } else {
                (yes, cancel)
            };
            let mut leading =
                Box::pin(w.execute(admission(&d, a.0, false), a.1, move || !rollback, |_, _| {}));
            let mut waiting =
                Box::pin(w.execute(admission(&d, b.0, false), b.1, || true, |_, _| {}));
            let mut lifecycle = Box::pin(d.receipts.write());
            // Both requests arrive before the journal can finish the first.
            // Queue the exclusive lifecycle writer behind the leading receipt.
            poll_fn(|cx| {
                assert!(leading.as_mut().poll(cx).is_pending());
                assert!(waiting.as_mut().poll(cx).is_pending());
                assert!(lifecycle.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            release.send(()).unwrap();
            blocker.wait().await.unwrap();
            let (leading, lifecycle) = tokio::join!(leading, lifecycle);
            // The decision turn is now free. An immediate try_read would
            // return unavailable here and hide the winner's revision.
            poll_fn(|cx| {
                assert!(waiting.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            drop(lifecycle);
            let waiting = waiting.await;
            let committed = if rollback {
                assert!(matches!(leading, Err(Refusal::Forbidden)));
                waiting.unwrap()
            } else {
                assert_eq!(waiting.unwrap_err().code(), "conflict");
                leading.unwrap()
            };
            assert!(
                matches!(committed, Outcome::Applied { revision: 1, seq: 2, cost } if cost.data_statements() <= 2)
            );
            let cancelled = cancel_first != rollback;
            assert_eq!(w.views.operation("id1", "cancel").is_some(), cancelled);
            assert_eq!(w.views.operation("id2", "accept").is_some(), !cancelled);
            if cancelled {
                // A late HTTP reply may reach the same conflict, whichever
                // revision it names, only while it still covers the exact
                // cancelled target and inviter.
                let mut actor = connect_store::Actor {
                    credential_id: "guest".into(),
                    identity_id: "id2".into(),
                    scope: connect_store::Scope {
                        operations: vec!["session.accept".into()],
                        recipients: vec!["id1".into(), "id2".into()],
                    },
                    expires_at: i64::MAX,
                };
                let late = req("late", Some(0), accept());
                assert!(w.views.allows(&d, 101, &actor, &late));
                let later = req("late", Some(1), accept());
                assert!(w.views.allows(&d, 101, &actor, &later));
                for reply in [&late, &later] {
                    let answered = w.execute(
                        admission(&d, 2, false),
                        reply.clone(),
                        || true,
                        |_, _| panic!("a late reply reached publication"),
                    );
                    assert_eq!(answered.await.unwrap_err().code(), "conflict");
                    assert!(w.views.operation("id2", "late").is_none());
                }
                actor.scope.recipients = vec!["id2".into()];
                for reply in [&late, &later] {
                    assert!(!w.views.allows(&d, 101, &actor, reply));
                }
                // Somebody of the conversation who was never invited.
                let wider = active((1..=5).map(member).collect());
                actor.scope.recipients = vec!["id1".into(), "id2".into()];
                assert!(w.views.allows(&wider, 101, &actor, &later));
                actor.identity_id = "id5".into();
                actor.scope.recipients.push("id5".into());
                for reply in [&late, &later] {
                    assert!(!w.views.allows(&wider, 101, &actor, reply));
                }
            }
        }
    }
}

#[tokio::test]
async fn additional_invitation_waits_for_the_decision_then_checks_revision_and_authority() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("extend.sqlite"));
    let d = room();
    w.execute(
        admission(&d, 1, true),
        req("create", None, invite(&["id2"])),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();

    // Hold the journal so acceptance is proposed but has no visible receipt.
    let (entered, running) = oneshot::channel();
    let (release, parked) = std::sync::mpsc::channel();
    let blocker = w
        .journal
        .try_write(move |_| {
            entered.send(()).unwrap();
            parked
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            Ok(())
        })
        .unwrap();
    running.await.unwrap();
    let mut decision = Box::pin(w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    ));
    let extend = |id: &str, current: bool| {
        Box::pin(w.execute(
            admission(&d, 1, false),
            req(id, Some(0), invite(&["pid3"])),
            move || current,
            |_, _| panic!("a stale invitation reached publication"),
        ))
    };
    let mut stale = extend("extend", true);
    let mut revoked = extend("withdrawn", false);
    poll_fn(|cx| {
        assert!(decision.as_mut().poll(cx).is_pending());
        assert!(stale.as_mut().poll(cx).is_pending());
        assert!(revoked.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    release.send(()).unwrap();
    blocker.wait().await.unwrap();
    let (decision, stale, revoked) = tokio::join!(decision, stale, revoked);
    assert!(matches!(
        decision.unwrap(),
        Outcome::Applied {
            revision: 1,
            seq: 2,
            ..
        }
    ));
    assert_eq!(stale.unwrap_err(), Refusal::StaleRevision);
    assert_eq!(revoked.unwrap_err(), Refusal::Forbidden);
    assert!(w.views.operation("id1", "extend").is_none());
    assert!(w.views.operation("id1", "withdrawn").is_none());

    // Neither refusal spent a journal sequence. The new revision still
    // permits a real invitation to the same third participant.
    let fresh = w
        .execute(
            admission(&d, 1, false),
            req("fresh", Some(1), invite(&["pid3"])),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
    assert!(
        matches!(fresh, Outcome::Applied { revision: 2, seq: 3, cost } if cost.data_statements() <= 2)
    );
}

// A command that finds receipt admission held by a writer queues behind it
// instead of being refused. Close and withdrawal take the same exclusive cut.
#[tokio::test]
async fn a_command_waits_for_a_held_receipt_writer_then_commits() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("wait.sqlite"));
    let d = room();
    let held = d.receipts.clone().write_owned().await;
    let create = w.execute(
        admission(&d, 1, true),
        req("create", None, invite(&["id2", "pid3", "pid4"])),
        || true,
        |_, _| {},
    );
    tokio::pin!(create);
    let waiting = tokio::time::timeout(std::time::Duration::from_millis(200), &mut create).await;
    assert!(
        waiting.is_err(),
        "the command must wait while the writer holds receipts"
    );
    drop(held);
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(5), create)
        .await
        .expect("released receipts admit the waiting command");
    assert!(
        matches!(
            outcome,
            Ok(Outcome::Applied {
                revision: 0,
                seq: 1,
                ..
            })
        ),
        "{outcome:?}"
    );
}

// A writer that never releases gives Deadline, not Unavailable, and the
// waiting command records nothing: the same operation ID commits afterwards
// as the Session's first fact.
#[tokio::test]
async fn a_deadline_that_passes_while_waiting_gives_deadline_and_records_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("deadline.sqlite"));
    let d = room();
    let held = d.receipts.clone().write_owned().await;
    let mut late = admission(&d, 1, true);
    late.deadline = tick(w.clock) + 150;
    let refused = w
        .execute(
            late,
            req("create", None, invite(&["id2", "pid3", "pid4"])),
            || true,
            |_, _| {},
        )
        .await;
    assert!(matches!(refused, Err(Refusal::Deadline)), "{refused:?}");
    assert_eq!(Refusal::Deadline.code(), "deadline-exceeded");
    assert!(w
        .journal
        .read(|r| r.session_original(9, 1, "create"))
        .await
        .unwrap()
        .value
        .is_none());
    drop(held);
    first(&w, &d).await;
}

#[tokio::test]
async fn local_opening_proves_only_the_original_room_and_never_recovered_history() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("opening.sqlite");
    let w = writer(&path);
    let d = room();
    assert!(w.views.local_opening(11, "room", "call").is_none());
    first(&w, &d).await;
    let slot = w.views.local_opening(11, "room", "call").unwrap();
    assert!(w
        .runtime
        .read(slot, |s| s.has_membership_owner()
            && s.conversation() == Some("room"))
        .unwrap());
    for (key, room, session) in [
        (12, "room", "call"),
        (11, "other", "call"),
        (11, "room", "other"),
    ] {
        assert!(w.views.local_opening(key, room, session).is_none());
    }
    drop(w);
    let recovered = writer(&path);
    recovered
        .recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert!(recovered.views.session("call").is_some());
    assert!(recovered.views.local_opening(11, "room", "call").is_none());
}
