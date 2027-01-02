#![allow(clippy::unwrap_used)]
use super::*;
#[path = "tests/answers.rs"]
mod answers;
#[path = "tests/consultation.rs"]
mod consultation;
#[path = "tests/conversation_close.rs"]
mod conversation_close;
#[path = "tests/invitation_delivery.rs"]
mod invitation_delivery;
#[path = "tests/routed_call.rs"]
mod routed_call;
#[path = "tests/task_session.rs"]
mod task_session;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

fn config() -> connect_durable::Config {
    connect_durable::Config {
        installation_id: [0x11; 16],
        id_secret: [0x42; 32],
        meter: true,
        owner_epoch: 1,
        ..Default::default()
    }
}
pub(super) fn writer(path: &std::path::Path) -> Writer {
    Writer {
        catalog: Default::default(),
        delivery: Default::default(),
        views: Default::default(),
        host: Default::default(),
        bindings: Default::default(),
        gate: Arc::new(|_, open| open()),
        runtime: Arc::new(Runtime::new(4, 32)),
        journal: Arc::new(Durable::open(path, config()).unwrap()),
        clock: Instant::now(),
        limits: SessionLimits::default(),
    }
}
fn member(i: i64) -> Member {
    Member {
        principal: i,
        kind: connect_protocol::provisioning::IdentityKind::Human,
        identity: format!("id{i}"),
        participant: format!("pid{i}"),
        epoch: 1,
        role: "participant".into(),
    }
}
pub(super) fn room() -> Arc<Directory> {
    Arc::new(
        Directory::new(
            TenantId::new("tenant").unwrap(),
            9,
            ConversationId::new("room").unwrap(),
            11,
            IdentityId::new("id1").unwrap(),
            0,
            (1..=4).map(member).collect(),
        )
        .unwrap(),
    )
}
pub(super) fn admission(directory: &Arc<Directory>, i: i64, initial: bool) -> Admission {
    Admission {
        codec: None,
        closing: None,
        original_request: None,
        follows: None,
        silences: None,
        intervals: None,
        gateway_digest: None,
        record_retention: None,
        actor: Actor::member(IdentityId::new(member(i).identity).unwrap()),
        directory: directory.clone(),
        session_k: 101,
        deadline: 60_000,
        occurred_ms: 1_765_432_100_000,
        initial,
        pending: None,
    }
}
pub(super) fn req(id: &str, expected_revision: Option<u64>, action: Action) -> Request {
    Request {
        operation_id: id.into(),
        session_id: "call".into(),
        conversation_id: "room".into(),
        expected_revision,
        action,
        by_participant: None,
    }
}
fn invite(targets: &[&str]) -> Action {
    Action::Invite {
        participants: targets.iter().map(|s| s.to_string()).collect(),
        medium: "voice".into(),
        intent: "conference".into(),
        capabilities: json!({"audio":["opus"]}),
    }
}
pub(super) fn accept() -> Action {
    Action::Accept {
        capabilities: json!({"audio":["opus"]}),
    }
}
pub(super) fn slot(w: &Writer) -> SlotRef {
    w.runtime
        .resolve(&SessionKey {
            tenant: TenantId::new("tenant").unwrap(),
            session: SessionId::new("call").unwrap(),
        })
        .unwrap()
}
pub(super) async fn first(w: &Writer, d: &Arc<Directory>) {
    let r = w
        .execute(
            admission(d, 1, true),
            req("create", None, invite(&["id2", "pid3", "pid4"])),
            || true,
            |_, _| {},
        )
        .await
        .unwrap();
    assert!(matches!(
        r,
        Outcome::Applied {
            revision: 0,
            seq: 1,
            ..
        }
    ));
}

#[tokio::test]
async fn one_session_reinvite_writes_one_fact_and_one_audience_without_the_old_tables() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    let first_target = admission(&d, 2, false);
    let old = w
        .runtime
        .read_membership(slot(&w), |m| m.pending_invitation(&first_target.actor))
        .unwrap()
        .unwrap();
    w.execute(
        first_target,
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    w.execute(
        admission(&d, 2, false),
        req(
            "leave",
            Some(1),
            Action::Leave {
                participant_id: "pid2".into(),
            },
        ),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let mut request = req("reinvite", Some(2), invite(&["pid2"]));
    let checks = Arc::new(AtomicUsize::new(0));
    let checking = checks.clone();
    let start = Instant::now();
    let applied = w
        .execute(
            admission(&d, 1, false),
            request.clone(),
            move || checking.fetch_add(1, Ordering::AcqRel) == 0,
            |_, decision| assert_eq!(decision.revision, 3),
        )
        .await
        .unwrap();
    let elapsed = start.elapsed();
    let Outcome::Applied {
        seq,
        revision,
        cost,
    } = applied
    else {
        panic!("missing new decision")
    };
    assert_eq!((seq, revision, checks.load(Ordering::Acquire)), (4, 3, 1));
    assert_eq!(cost.data_statements(), 2);
    assert_eq!(cost.control_statements, 2);
    eprintln!(
        "owner_reinvite sessions=1 targets=1 seq={seq} data={} control={} vm={} us={}",
        cost.data_statements(),
        cost.control_statements,
        cost.vm_steps,
        elapsed.as_micros()
    );
    assert!(matches!(
        w.execute(
            admission(&d, 1, false),
            request.clone(),
            || true,
            |_, _| panic!("republication")
        )
        .await
        .unwrap(),
        Outcome::Replay { revision: 3 }
    ));
    request.action = invite(&["pid3"]);
    assert!(matches!(
        w.execute(admission(&d, 1, false), request, || true, |_, _| {})
            .await,
        Err(Refusal::Conflict)
    ));
    let mut stale = admission(&d, 2, false);
    stale.pending = Some(old);
    assert!(w
        .execute(stale, req("stale", Some(3), accept()), || true, |_, _| {})
        .await
        .is_err());
    assert_eq!(
        w.runtime
            .read_membership(slot(&w), |m| m.revision())
            .unwrap(),
        3
    );
    drop(w);
    let reopened = writer(&path);
    let entries = reopened
        .journal
        .read(|r| r.session_history(9, 11, 0, 32))
        .await
        .unwrap()
        .value;
    assert_eq!(entries.len(), 4);
    let sid = SessionId::new("call").unwrap();
    assert_eq!(
        reopened
            .recover(d.clone(), sid.clone(), 101, || false)
            .await,
        Err(Refusal::Forbidden)
    );
    assert!(reopened
        .runtime
        .resolve(&SessionKey {
            tenant: d.tenant.clone(),
            session: sid.clone()
        })
        .is_err());
    let recovered = reopened
        .recover(d.clone(), sid.clone(), 101, || true)
        .await
        .unwrap();
    assert_eq!(
        reopened
            .runtime
            .read_membership(recovered, |m| m.revision())
            .unwrap(),
        3
    );
    assert!(reopened
        .recover(d.clone(), sid, 101, || true)
        .await
        .is_err());
    assert!(matches!(
        reopened
            .execute(
                admission(&d, 1, false),
                req("reinvite", Some(2), invite(&["pid2"])),
                || true,
                |_, _| panic!("duplicate effect")
            )
            .await,
        Ok(Outcome::Replay { revision: 3 })
    ));
    let mut crossed = admission(&d, 2, false);
    crossed.session_k = 102;
    assert!(matches!(
        reopened
            .execute(crossed, req("after", Some(3), accept()), || true, |_, _| {})
            .await,
        Err(Refusal::WrongScope)
    ));
    assert!(matches!(
        reopened
            .execute(
                admission(&d, 2, false),
                req("after", Some(3), accept()),
                || true,
                |_, _| {}
            )
            .await,
        Ok(Outcome::Applied {
            seq: 5,
            revision: 4,
            ..
        })
    ));
    let last = entries.last().unwrap();
    assert_eq!(last.seq, 4);
    let body: Body = serde_json::from_slice(&last.fact.body).unwrap();
    assert_eq!(body.request.operation_id, "reinvite");
    assert_eq!(body.targets, vec![member(2)]);
    assert!(last
        .fact
        .deliveries
        .iter()
        .any(|r| r.recipient_k == 2 && r.membership_epoch == Some(1)));
}

/// Signed admission leaves a repeated person to this owner. It answers
/// `invalid-request` only after it knows that the caller may invite.
#[tokio::test]
async fn a_repeated_invitee_is_an_invalid_request_only_for_a_caller_who_may_invite() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    let twice = || invite(&["id2", "pid2"]);
    let opening = w
        .execute(
            admission(&d, 1, true),
            req("twice", None, twice()),
            || true,
            |_, _| panic!("published a refused opening"),
        )
        .await;
    assert!(matches!(opening, Err(Refusal::InvalidRequest)));
    // The refused opening left nothing behind that blocks a correct one. More
    // people can be invited once the first has accepted.
    let invited = req("create", None, invite(&["pid3"]));
    let accepted = req("accept", Some(0), accept());
    for (admitted, request) in [
        (admission(&d, 1, true), invited),
        (admission(&d, 3, false), accepted),
    ] {
        let applied = w.execute(admitted, request, || true, |_, _| {}).await;
        assert!(matches!(applied, Ok(Outcome::Applied { .. })));
    }
    for (caller, expected) in [(1, "invalid-request"), (3, "forbidden")] {
        let refused = w
            .execute(
                admission(&d, caller, false),
                req("again", Some(1), twice()),
                || true,
                |_, _| panic!("published a refused invitation"),
            )
            .await;
        assert_eq!(refused.unwrap_err().code(), expected);
    }
}

#[tokio::test]
async fn revoke_at_writer_rolls_back_before_publication_and_same_original_can_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    first(&w, &d).await;
    let command = req("accept", Some(0), accept());
    let refused = w
        .execute(
            admission(&d, 2, false),
            command.clone(),
            || false,
            |_, _| panic!("exposed failed decision"),
        )
        .await;
    assert!(matches!(refused, Err(Refusal::Forbidden)), "{refused:?}");
    assert_eq!(
        w.runtime
            .read_membership(slot(&w), |m| m.revision())
            .unwrap(),
        0
    );
    assert!(w
        .journal
        .read(|r| r.session_original(9, 2, "accept"))
        .await
        .unwrap()
        .value
        .is_none());
    assert!(matches!(
        w.execute(admission(&d, 2, false), command, || true, |_, _| {})
            .await
            .unwrap(),
        Outcome::Applied { seq: 2, .. }
    ));
}

#[test]
fn activation_refuses_duplicate_keys_and_ambiguous_identity_aliases() {
    let mut other = member(2);
    other.participant = member(1).identity;
    for rows in [vec![member(1), other], vec![member(1), member(1)]] {
        assert!(Directory::new(
            TenantId::new("tenant").unwrap(),
            9,
            ConversationId::new("room").unwrap(),
            11,
            IdentityId::new("id1").unwrap(),
            0,
            rows
        )
        .is_err());
    }
}

#[tokio::test]
async fn losing_the_request_future_does_not_abandon_a_writer_or_dispatch_twice() {
    for authorized in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("session.sqlite"));
        let d = room();
        first(&w, &d).await;
        let (arrived, mut waiting) = tokio::sync::mpsc::unbounded_channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let blocked = std::sync::Mutex::new(blocked);
        let posts = Arc::new(AtomicUsize::new(0));
        let seen = posts.clone();
        let request = req("gone", Some(0), accept());
        let mut call = Box::pin(w.execute(
            admission(&d, 2, false),
            request.clone(),
            move || {
                let _ = arrived.send(());
                blocked
                    .lock()
                    .unwrap()
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .is_ok()
                    && authorized
            },
            move |_, _| {
                seen.fetch_add(1, Ordering::AcqRel);
            },
        ));
        tokio::select! {
            result = &mut call => panic!("writer returned before release: {result:?}"),
            result = waiting.recv() => result.unwrap(),
        }
        drop(call);
        assert_eq!(
            w.runtime
                .read_membership(slot(&w), |m| m.revision())
                .unwrap(),
            0
        );
        release.send(()).unwrap();
        let fact = w
            .journal
            .read(|r| r.session_original(9, 2, "gone"))
            .await
            .unwrap()
            .value;
        assert_eq!(fact.is_some(), authorized);
        assert_eq!(posts.load(Ordering::Acquire), usize::from(authorized));
        let result = w
            .execute(admission(&d, 2, false), request, || true, |_, _| {})
            .await
            .unwrap();
        match (authorized, result) {
            (true, Outcome::Replay { revision: 1 })
            | (
                false,
                Outcome::Applied {
                    revision: 1,
                    seq: 2,
                    ..
                },
            ) => {}
            _ => panic!("lost waiter changed the final disposition"),
        }
        assert_eq!(posts.load(Ordering::Acquire), usize::from(authorized));
    }
}

#[tokio::test]
async fn storage_failure_resolves_only_the_exact_committed_original() {
    #[derive(Clone, Copy, Debug)]
    enum Evidence {
        BeforePrecommit,
        RolledBack,
        Committed,
        WrongEpoch,
        WrongSequence,
    }
    use Evidence::*;
    for evidence in [
        BeforePrecommit,
        RolledBack,
        Committed,
        WrongEpoch,
        WrongSequence,
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("session.sqlite"));
        let d = room();
        first(&w, &d).await;
        let slot = slot(&w);
        let request = MembershipRequest {
            actor: admission(&d, 2, false).actor,
            original: Original {
                id: OriginalId::new("missing").unwrap(),
                digest: hex::encode([42; 32]),
            },
            expected: Some(0),
            deadline: 60_000,
            action: MembershipAction::Accept,
        };
        let MembershipStage::Write { stamp, intent } = w
            .runtime
            .stage_membership(slot, tick(w.clock), request.clone())
            .unwrap()
        else {
            panic!("expected first submission")
        };
        let mut fact = Fact {
            tenant_k: d.tenant_k,
            conversation_k: Some(d.conversation_k),
            session_k: Some(101),
            subject_kind: SUBJECT_SESSION,
            subject_k: 101,
            revision: Some(intent.revision as i64),
            actor_k: 2,
            occurred_ms: 1_765_432_100_000,
            phase: Phase::Immediate {
                mutation_id: "missing".into(),
                digest: [42; 32],
            },
            body: serde_jcs::to_vec(&req("missing", Some(0), accept())).unwrap(),
            deliveries: recipients(&d, &stamp).unwrap(),
        };
        fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
        let runtime = w.runtime.clone();
        let gate = stamp.clone();
        let written = fact.clone();
        let journal = w
            .journal
            .write(move |tx| {
                let ids = tx.append_session_facts(&[written])?;
                if matches!(evidence, BeforePrecommit) {
                    return Err(Storage::Storage);
                }
                runtime.precommit_membership(&gate, 2, true).unwrap();
                if matches!(evidence, RolledBack) {
                    return Err(Storage::Storage);
                }
                Ok(ids[0])
            })
            .await;
        let sequence = match evidence {
            BeforePrecommit => {
                assert!(journal.is_err());
                0
            }
            RolledBack => {
                assert!(journal.is_err());
                2
            }
            WrongSequence => journal.unwrap().value + 1,
            WrongEpoch => {
                fact.deliveries[0].membership_epoch = Some(99);
                journal.unwrap().value
            }
            Committed => journal.unwrap().value,
        };
        let posts = Arc::new(AtomicUsize::new(0));
        let seen = posts.clone();
        let outcome = receipt::lost_result(
            &w,
            slot,
            stamp.clone(),
            fact,
            sequence,
            move |_, decision| {
                assert_eq!(decision.revision, 1);
                seen.fetch_add(1, Ordering::AcqRel);
            },
        )
        .await;
        let retry = w.runtime.stage_membership(slot, tick(w.clock), request);
        match evidence {
            BeforePrecommit | RolledBack => {
                assert!(matches!(outcome, Err(Refusal::Unavailable)));
                let MembershipStage::Write { stamp, .. } = retry.unwrap() else {
                    panic!("confirmed rollback lost original")
                };
                w.runtime
                    .finish_membership(&stamp, tick(w.clock), MembershipWrite::RolledBack)
                    .unwrap();
            }
            Committed => {
                let Outcome::Applied {
                    seq,
                    revision,
                    cost,
                } = outcome.unwrap()
                else {
                    panic!("lost a committed decision")
                };
                assert_eq!((seq, revision, cost.data_statements()), (2, 1, 2));
                assert!(matches!(retry, Ok(MembershipStage::Replay { revision: 1 })));
            }
            WrongEpoch | WrongSequence => {
                assert!(matches!(outcome, Err(Refusal::Unavailable)));
                assert!(matches!(retry, Err(Refusal::Unavailable)));
                assert_eq!(w.runtime.read_membership(slot, |m| m.revision()), Ok(0));
                assert!(w.runtime.close(slot).is_err());
            }
        }
        assert_eq!(
            posts.load(Ordering::Acquire),
            matches!(evidence, Committed) as usize
        );
        // Only an outcome that stays unclear ends anybody's audio.
        assert_eq!(
            w.host.silenced.load(Ordering::Acquire),
            matches!(evidence, WrongEpoch | WrongSequence) as usize
        );
    }
}

#[tokio::test]
async fn recovery_refuses_an_incomplete_audience_without_publishing_the_prefix() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    let Stage::Append(_, _, mut next, _, _) = w
        .turn()
        .stage(
            &w.runtime,
            admission(&d, 2, false),
            req("accept", Some(0), accept()),
            Some(&w),
        )
        .unwrap()
    else {
        panic!()
    };
    assert!(next.deliveries.pop().is_some());
    w.journal
        .write(move |tx| tx.append_session_facts(&[next]))
        .await
        .unwrap();
    drop(w);
    let w = writer(&path);
    let sid = SessionId::new("call").unwrap();
    assert_eq!(
        w.recover(d.clone(), sid.clone(), 101, || true).await,
        Err(Refusal::Conflict)
    );
    assert!(w
        .runtime
        .resolve(&SessionKey {
            tenant: d.tenant.clone(),
            session: sid
        })
        .is_err());
}

#[tokio::test]
async fn expiry_before_admission_never_opens_a_session() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let d = room();
    let mut expired = admission(&d, 1, true);
    expired.deadline = 0;
    assert!(matches!(
        w.execute(
            expired,
            req("create", None, invite(&["id2"])),
            || panic!(),
            |_, _| panic!()
        )
        .await,
        Err(Refusal::Deadline)
    ));
    assert!(w
        .runtime
        .resolve(&SessionKey {
            tenant: d.tenant.clone(),
            session: SessionId::new("call").unwrap()
        })
        .is_err());
}

/// Invoked by the service startup test on its actual installation handle.
pub(crate) async fn exercise_owner(
    w: &Writer,
    world: &crate::session_runtime::durable_open::TestStore,
) {
    // Shared installations require the real tenant and principal keys. The
    // Conversation already owns "create", so use a distinct Session original.
    let input = world
        .store
        .runtime_session_directory(&world.conversation)
        .unwrap();
    let peer = input
        .members
        .iter()
        .find(|m| m.member.identity_id != world.owner)
        .unwrap();
    let tenant = TenantId::new(world.store.installation_id().unwrap()).unwrap();
    let d = Arc::new(Directory::test_provisioned(&tenant, &input).unwrap());
    let session = SessionId::new("call").unwrap();
    let session_k = Writer::allocate(&d, &session);
    // Binding the writer journals both identities' durable key assignments
    // first. Verify exactly those facts, then expect the Session facts next.
    let setup = w
        .journal
        .read(|r| r.session_recovery(0, 16))
        .await
        .unwrap()
        .value;
    assert!(crate::session_runtime::durable_open::TestStore::after_assignments(&setup).is_empty());
    let base = setup.last().map_or(0, |entry| entry.seq);
    for (identity, operation, revision, action) in [
        (
            &world.owner,
            "session-invite",
            None,
            invite(&[&peer.member.participant_id]),
        ),
        (
            &peer.member.identity_id,
            "session-accept",
            Some(0),
            accept(),
        ),
    ] {
        let mut grant = admission(&d, 1, revision.is_none());
        grant.session_k = session_k;
        grant.actor = Actor::member(IdentityId::new(identity).unwrap());
        let mut request = req(operation, revision, action);
        request.conversation_id = world.conversation.clone();
        let pin = input.clone();
        let result = w
            .execute(grant, request, move || pin.current(), |_, _| {})
            .await
            .unwrap();
        assert!(
            matches!(result, Outcome::Applied { revision: actual, seq, .. }
            if actual == revision.map_or(0, |r| r + 1) && seq == base + actual as i64 + 1)
        );
    }
    assert_eq!(
        w.runtime
            .read_membership(
                w.runtime.resolve(&SessionKey { tenant, session }).unwrap(),
                |m| m.revision()
            )
            .unwrap(),
        1
    );
    let tenant_k = input.tenant_k;
    let facts = w
        .journal
        .read(move |read| read.session_subject(tenant_k, SUBJECT_SESSION, session_k, 0, 64))
        .await
        .unwrap()
        .value;
    assert_eq!(facts.len(), 2);
    assert!(facts
        .iter()
        .all(|entry| entry.fact.conversation_k == Some(world.conversation_k)));
    assert_eq!(facts[1].fact.actor_k, peer.principal_k);
}

#[tokio::test]
async fn withdrawing_an_identity_fences_all_dependent_sessions_before_dispatch_and_survives_restart(
) {
    use connect_session_runtime::membership::{PresenceState, RevocationCause};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("session.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    let mut other = admission(&d, 1, true);
    other.session_k = 102;
    let mut command = req("open-second", None, invite(&["id2", "id3"]));
    command.session_id = "second".into();
    w.execute(other, command, || true, |_, _| {}).await.unwrap();
    let pid = ParticipantId::new("pid2").unwrap();
    let other = w
        .runtime
        .resolve(&SessionKey {
            tenant: d.tenant.clone(),
            session: SessionId::new("second").unwrap(),
        })
        .unwrap();
    let mut calls = 0;
    w.withdraw(
        &d,
        &Original {
            id: OriginalId::new("binding-close").unwrap(),
            digest: "original".into(),
        },
        &IdentityId::new("id2").unwrap(),
        RevocationCause::IdentityRevoked,
        1_765_432_100_100,
        |_, decision| {
            assert!(decision.intent.is_none());
            for s in [slot(&w), other] {
                assert_eq!(
                    w.runtime
                        .read_membership(s, |m| m.presence(&pid).unwrap().state)
                        .unwrap(),
                    PresenceState::Removed
                );
            }
            calls += 1;
        },
    )
    .await
    .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(d.owner.lock().unwrap().dependents(&pid).count(), 0);
    assert!(matches!(
        w.execute(
            admission(&d, 2, false),
            req("revoked", Some(1), accept()),
            || true,
            |_, _| panic!()
        )
        .await,
        Err(Refusal::Forbidden)
    ));
    assert!(matches!(
        w.execute(
            admission(&room(), 3, false),
            req("alias", Some(1), accept()),
            || true,
            |_, _| panic!()
        )
        .await,
        Err(Refusal::WrongScope)
    ));
    w.execute(
        admission(&d, 3, false),
        req("join-three", Some(1), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    drop(w);
    drop(d);
    let fresh = writer(&path);
    let active = Arc::new(
        Directory::new(
            TenantId::new("tenant").unwrap(),
            9,
            ConversationId::new("room").unwrap(),
            11,
            IdentityId::new("id1").unwrap(),
            1,
            [1, 3, 4].into_iter().map(member).collect(),
        )
        .unwrap(),
    );
    let recovered = fresh
        .recover(active.clone(), SessionId::new("call").unwrap(), 101, || {
            true
        })
        .await
        .unwrap();
    assert_eq!(
        fresh
            .runtime
            .read_membership(recovered, |m| m.revision())
            .unwrap(),
        2
    );
    assert_eq!(
        fresh
            .runtime
            .read_membership(recovered, |m| m.presence(&pid).unwrap().state)
            .unwrap(),
        PresenceState::Removed
    );
    assert_eq!(active.owner.lock().unwrap().dependents(&pid).count(), 0);
    assert_eq!(
        active
            .owner
            .lock()
            .unwrap()
            .dependents(&ParticipantId::new("pid3").unwrap())
            .count(),
        1
    );
}

#[tokio::test]
async fn multi_page_recovery_folds_only_the_named_session_with_gaps_in_sequence() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("paged.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("join", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    for n in 1..=68 {
        if n == 60 {
            let mut alias = admission(&d, 1, true);
            alias.session_k = 102;
            let mut another = req("another", None, invite(&["id2"]));
            another.session_id = "unrelated".into();
            w.execute(alias, another, || true, |_, _| {}).await.unwrap();
        }
        let role = if n % 2 == 1 {
            "observer"
        } else {
            "participant"
        };
        let change = req(
            &format!("role-{n}"),
            Some(n),
            Action::Role {
                participant_id: "pid2".into(),
                role: role.into(),
            },
        );
        w.execute(admission(&d, 1, false), change, || true, |_, _| {})
            .await
            .unwrap();
    }
    drop(w);
    drop(d);
    let w = writer(&path);
    let d = room();
    let restored = w
        .recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert_eq!(
        w.runtime
            .read_membership(restored, |m| m.revision())
            .unwrap(),
        69
    );
    assert!(w
        .runtime
        .resolve(&SessionKey {
            tenant: d.tenant.clone(),
            session: SessionId::new("unrelated").unwrap()
        })
        .is_err());
    let owner = d.owner.lock().unwrap();
    assert_eq!(
        owner.grants_held(
            &ParticipantId::new("pid2").unwrap(),
            &SessionId::new("call").unwrap()
        ),
        1
    );
}

/// Every change the call's capacity ledger is told of, in order.
pub(super) fn ledger(w: &Writer) -> Arc<std::sync::Mutex<Vec<connect_durable::SessionCharge>>> {
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    w.views
        .set_ledger(move |charge| log.lock().unwrap().push(*charge));
    seen
}

/// ALIGN-050. A call that ends because its connections went away, with no
/// command, gives back everything it still held of the installation's room.
#[tokio::test]
async fn a_call_that_ends_by_itself_gives_its_room_back() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let seen = ledger(&w);
    let d = room();
    first(&w, &d).await;
    // The invitation asked for its room in its own write.
    assert!(seen.lock().unwrap().is_empty());
    w.views
        .project_lifecycle("call", 0, "failed", 1_765_432_100_500, Some("media-lost"))
        .unwrap();
    let told = seen.lock().unwrap().clone();
    assert_eq!(told.len(), 1, "{told:?}");
    assert!(!told[0].admission);
    assert_eq!((told[0].rows, told[0].receipts), (0, 0));
    // An answer and a departure for three invited, a departure for the
    // caller, and the end.
    assert_eq!(told[0].before.receipts, 8);
    assert!(told[0].before.rows >= 8);
    assert_eq!(told[0].after, Default::default());
    // Told once: the state does not change again.
    w.views
        .project_lifecycle("call", 1, "failed", 1_765_432_100_600, Some("media-lost"))
        .unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);
}

/// ALIGN-050. Somebody whose access is withdrawn during a call no longer
/// holds room for an answer or a departure.
#[tokio::test]
async fn a_withdrawn_member_gives_their_share_of_the_room_back() {
    use connect_session_runtime::membership::RevocationCause;
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("session.sqlite"));
    let seen = ledger(&w);
    let d = room();
    first(&w, &d).await;
    w.withdraw(
        &d,
        &Original {
            id: OriginalId::new("binding-close").unwrap(),
            digest: "original".into(),
        },
        &IdentityId::new("id2").unwrap(),
        RevocationCause::IdentityRevoked,
        1_765_432_100_100,
        |_, _| {},
    )
    .await
    .unwrap();
    let told = seen.lock().unwrap().clone();
    assert_eq!(told.len(), 1, "{told:?}");
    assert_eq!((told[0].rows, told[0].receipts), (0, 0));
    assert_eq!(told[0].before.receipts, 8);
    // The answer and the departure of the one who was invited.
    assert_eq!(told[0].after.receipts, 6);
    assert!(told[0].after.rows < told[0].before.rows);
}

#[path = "races.rs"]
mod races;
#[path = "tests/retained_original.rs"]
mod retained_original;

#[tokio::test]
async fn codec_plan_commits_with_policy_and_recovers_its_separate_reference() {
    use crate::canonical_session_codecs::aggregate::{
        tests::{append_terminal_cancel, plan},
        Book,
    };
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("policy.sqlite");
    let w = writer(&path);
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let mut manager = admission(&d, 1, false);
    let frozen = Arc::new(plan());
    let reference = frozen.reference();
    manager.codec = Some(frozen);
    let request = req(
        "policy",
        Some(1),
        Action::Renegotiate {
            codec_preferences: vec!["opus".into()],
        },
    );
    let rollback = w
        .execute(
            manager.clone(),
            request.clone(),
            || false,
            |_, _| panic!("uncommitted policy"),
        )
        .await;
    assert!(rollback.is_err());
    let checked = reference.clone();
    assert!(w
        .journal
        .read(move |r| r.session_original(9, 1, &checked.operation_id))
        .await
        .unwrap()
        .value
        .is_none());
    let started = Instant::now();
    let response = w
        .execute(manager.clone(), request.clone(), || true, |_, _| {})
        .await
        .unwrap();
    let Outcome::Applied {
        seq,
        revision,
        cost,
    } = response
    else {
        panic!("policy was not new")
    };
    eprintln!(
        "one Session, two frozen codec targets, policy+admission {cost:?}, elapsed {:?}",
        started.elapsed()
    );
    assert_eq!(cost.data_statements(), 2);
    assert_eq!(revision, 2);
    let observed = w.views.operation("id1", "policy").unwrap();
    let reply = projection::control(&observed).unwrap();
    assert_eq!(reply.codec_reconciliation, Some(reference.clone()));
    assert_ne!(observed.record_id, reference.record_id);
    assert_ne!(observed.operation_id, reference.operation_id);
    manager.codec = None;
    let replay = w
        .execute(
            manager.clone(),
            request,
            || true,
            |_, _| panic!("replay cannot dispatch"),
        )
        .await
        .unwrap();
    assert!(matches!(replay, Outcome::Replay { revision: 2 }));
    let checked = reference.clone();
    let saved = w
        .journal
        .read(move |r| r.session_original(9, 1, &checked.operation_id))
        .await
        .unwrap()
        .value
        .unwrap();
    assert_eq!(saved.seq, seq + 1);
    assert!(saved.fact.deliveries.is_empty());
    let catalog = Catalog::load(&w.journal).await.unwrap();
    let book = Book::restore(&catalog.codecs).unwrap();
    book.finish_recovery(&w.journal).await.unwrap();
    let original = book
        .route("id1", &reference.operation_id)
        .unwrap()
        .unwrap()
        .record()
        .unwrap();
    assert_eq!(original.record_id, reference.record_id);
    assert_eq!(
        original.result.as_ref().unwrap()["counts"]["unavailable"],
        2
    );
    assert!(book
        .route("id2", &reference.operation_id)
        .unwrap()
        .is_none());
    let terminal = append_terminal_cancel(&w.journal, &plan(), saved.seq).await;
    let again = Catalog::load(&w.journal).await.unwrap();
    let restored = Book::restore(&again.codecs).unwrap();
    assert_eq!(
        restored
            .route("id1", "withdraw")
            .unwrap()
            .unwrap()
            .record()
            .unwrap(),
        terminal
    );
    // A queued cancel cannot use a proof captured before a newer topology.
    let (_, current) = w.views.result(&d, 101, &manager.actor, "policy").unwrap();
    let authorized = w.views.codec_member_fence(
        d.clone(),
        101,
        &current.actor,
        current.session.topology_revision,
    );
    assert!(authorized());
    w.execute(
        admission(&d, 2, false),
        req(
            "leave",
            Some(2),
            Action::Leave {
                participant_id: "pid2".into(),
            },
        ),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    assert!(!authorized());
    assert_eq!(
        restored
            .route("id1", &reference.operation_id)
            .unwrap()
            .unwrap()
            .record()
            .unwrap(),
        original
    );
}

#[path = "tests/end_attempt.rs"]
mod physical_end;

#[tokio::test]
async fn session_codec_storage_failure_rolls_back_policy_targets_and_native_effect_together() {
    use crate::canonical_session_codecs::aggregate::tests::plan;
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("codec-rollback.sqlite"));
    let d = room();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let mut manager = admission(&d, 1, false);
    let policy = Arc::new(plan());
    let reference = policy.reference();
    manager.codec = Some(policy);
    let request = req(
        "policy",
        Some(1),
        Action::Renegotiate {
            codec_preferences: vec!["opus".into()],
        },
    );
    let before = w.views.session("call").unwrap();
    let rollback = w
        .execute(
            manager.clone(),
            request.clone(),
            || false,
            |_, _| panic!("worker cannot observe a rolled back policy"),
        )
        .await;
    assert!(rollback.is_err());
    assert_eq!(w.views.session("call").unwrap(), before);
    assert!(w.views.operation("id1", "policy").is_none());
    assert!(w
        .journal
        .read(|r| r.session_recovery(2, 8))
        .await
        .unwrap()
        .value
        .is_empty());
    let applied = w
        .execute(manager.clone(), request.clone(), || true, |_, _| {})
        .await
        .unwrap();
    let Outcome::Applied { seq, cost, .. } = applied else {
        panic!("first policy")
    };
    assert_eq!(cost.data_statements(), 2);
    let history = w
        .journal
        .read(|r| r.session_recovery(2, 8))
        .await
        .unwrap()
        .value;
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].seq, seq);
    assert_eq!(history[1].seq, seq + 1);
    assert!(history[1].fact.deliveries.is_empty());
    assert_eq!(
        history[1].fact,
        manager.codec.as_ref().unwrap().admission().unwrap()
    );
    let receipt = projection::control(&w.views.operation("id1", "policy").unwrap()).unwrap();
    assert_eq!(receipt.codec_reconciliation, Some(reference));
    manager.codec = None;
    assert!(matches!(
        w.execute(
            manager,
            request,
            || true,
            |_, _| panic!("duplicate dispatch")
        )
        .await
        .unwrap(),
        Outcome::Replay { revision: 2 }
    ));
    assert_eq!(
        projection::control(&w.views.operation("id1", "policy").unwrap()).unwrap(),
        receipt
    );
    assert!(w
        .journal
        .read(move |r| r.session_recovery(seq + 1, 8))
        .await
        .unwrap()
        .value
        .is_empty());
}

// The boundary follows the durable delivery budget, not any fixture's
// default number of participants or provisioned connection count.
pub(super) fn end_boundary() -> (Arc<Directory>, usize, Request) {
    let first_over = (2..=SessionLimits::default().participants)
        .find(|&n| n * (n + 1) > connect_durable::session_journal::MAX_DELIVERIES)
        .unwrap();
    let directory = Directory::new(
        TenantId::new("tenant").unwrap(),
        9,
        ConversationId::new("room").unwrap(),
        11,
        IdentityId::new("id1").unwrap(),
        0,
        (1..=first_over as i64).map(member).collect(),
    )
    .unwrap();
    let targets = (2..=first_over)
        .map(|n| format!("id{n}"))
        .collect::<Vec<_>>();
    let command = req(
        "open-full",
        None,
        invite(&targets.iter().map(String::as_str).collect::<Vec<_>>()),
    );
    (Arc::new(directory), first_over, command)
}

#[tokio::test]
async fn session_end_fanout_reserves_room_before_new_invites_publish() {
    let tmp = tempfile::tempdir().unwrap();
    let (d, limit, full) = end_boundary();
    let w = writer(&tmp.path().join("too-large.sqlite"));
    let limits = connect_protocol::Limits {
        participants: limit,
        ..Default::default()
    };
    w.views.set_limits(&limits);
    assert!(matches!(
        w.execute(
            admission(&d, 1, true),
            full.clone(),
            || true,
            |_, _| panic!("published")
        )
        .await,
        Err(Refusal::Capacity)
    ));
    assert!(w.views.session("call").is_none());
    assert!(w
        .journal
        .read(|r| r.session_recovery(0, 1))
        .await
        .unwrap()
        .value
        .is_empty());

    let w = writer(&tmp.path().join("boundary.sqlite"));
    w.views.set_limits(&limits);
    let mut smaller = full;
    let Action::Invite { participants, .. } = &mut smaller.action else {
        unreachable!()
    };
    let last = participants.pop().unwrap();
    w.execute(admission(&d, 1, true), smaller, || true, |_, _| {})
        .await
        .unwrap();
    w.execute(
        admission(&d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    assert!(matches!(
        w.execute(
            admission(&d, 1, false),
            req("last", Some(1), invite(&[last.as_str()])),
            || true,
            |_, _| panic!("published")
        )
        .await,
        Err(Refusal::Capacity)
    ));
    assert_eq!(w.views.session("call").unwrap().topology_revision, 1);
    assert!(w
        .journal
        .read(|r| r.session_recovery(2, 1))
        .await
        .unwrap()
        .value
        .is_empty());
    // A smaller configured limit must not strand the prior commitments.
    w.views.set_limits(&connect_protocol::Limits::default());
    w.execute(
        admission(&d, 2, false),
        req(
            "leave",
            Some(1),
            Action::Leave {
                participant_id: "pid2".into(),
            },
        ),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let mut grant = admission(&d, 1, false);
    grant.record_retention = Some(Default::default());
    w.execute(
        grant,
        req(
            "finish",
            Some(2),
            Action::End {
                reason_code: 0,
                reason: "done".into(),
            },
        ),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    assert_eq!(w.views.session("call").unwrap().state, "ended");
}

#[tokio::test]
async fn end_budget_charges_long_identity_departures_before_a_delivery_safe_invitation() {
    // At 63 appearances the 4,032 deliveries fit. The individually addressed
    // Left facts are too large even before charging the parent and Task.
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("wide.sqlite"));
    let mut people = vec![member(1)];
    for i in 2..=63 {
        let mut person = member(i);
        person.identity = format!("id_{i:065}");
        person.participant = format!("pid_{i:064}");
        people.push(person);
    }
    let targets = people
        .iter()
        .skip(1)
        .map(|m| m.identity.clone())
        .collect::<Vec<_>>();
    let d = Arc::new(
        Directory::new(
            TenantId::new("tenant").unwrap(),
            9,
            ConversationId::new("room").unwrap(),
            11,
            IdentityId::new("id1").unwrap(),
            0,
            people,
        )
        .unwrap(),
    );
    w.views.set_limits(&connect_protocol::Limits {
        participants: 64,
        ..Default::default()
    });
    let action = |count: usize| {
        req(
            "wide",
            None,
            invite(
                &targets[..count]
                    .iter()
                    .map(String::as_str)
                    .collect::<Vec<_>>(),
            ),
        )
    };
    assert!(matches!(
        w.execute(
            admission(&d, 1, true),
            action(62),
            || true,
            |_, _| panic!("published")
        )
        .await,
        Err(Refusal::Capacity)
    ));
    assert!(w.views.session("call").is_none());
    assert!(w
        .journal
        .read(|r| r.session_recovery(0, 1))
        .await
        .unwrap()
        .value
        .is_empty());
    // Neither the operation name nor its room was consumed on refusal.
    w.execute(admission(&d, 1, true), action(2), || true, |_, _| {})
        .await
        .unwrap();
}
