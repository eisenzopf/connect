//! Exercise the production owner, registration races and the signed reply boundary.
use super::super::delivery::{Resolution, Source, Visibility};
use super::*;
use crate::canonical_invitations::invitation_frame;
use std::time::Duration;

// Startup elects the main Session from all ordered openings before it
// hydrates a subject. The per-Session replay cannot infer sibling order.
async fn reopen(path: &std::path::Path) -> Writer {
    let mut w = writer(path);
    w.catalog = Arc::new(Catalog::load(&w.journal).await.unwrap());
    w.views.seed(&w.catalog);
    w.delivery.prepare();
    w
}

fn batch(w: &Writer, operation: &str) -> Arc<[Source]> {
    w.delivery
        .batch("call", &projection::record_id("tenant", "id1", operation))
        .unwrap()
}
fn reject() -> Action {
    Action::Reject {
        reason_code: 603,
        reason: "declined".into(),
    }
}
fn cancel() -> Action {
    Action::Cancel {
        reason_code: 487,
        reason: "withdrawn".into(),
    }
}
async fn settled(source: &Source) -> Arc<Resolution> {
    tokio::time::timeout(Duration::from_secs(2), source.invalidated())
        .await
        .unwrap();
    source.resolved().unwrap()
}

#[tokio::test]
async fn one_fanout_shares_an_original_and_each_signed_target_has_its_own_decision() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("fanout"));
    let d = room();
    w.delivery.prepare();
    let request = req("create", None, invite(&["id2", "pid3", "pid4"]));
    let Outcome::Applied { cost, .. } = w
        .execute(admission(&d, 1, true), request.clone(), || true, |_, _| {})
        .await
        .unwrap()
    else {
        panic!()
    };
    assert!(cost.data_statements() <= 2);
    let targets = batch(&w, "create");
    assert_eq!(targets.len(), 3);
    assert!(w
        .delivery
        .batch("call", &projection::record_id("tenant", "id2", "create"))
        .is_none());
    assert!(w
        .delivery
        .batch("other", &projection::record_id("tenant", "id1", "create"))
        .is_none());
    let mut ids = std::collections::BTreeSet::new();
    for s in targets.iter() {
        assert!(Arc::ptr_eq(&s.offer, &targets[0].offer));
        assert!(ids.insert(s.decision_id()));
        assert_eq!(s.target.epoch, 1);
        assert_eq!(s.offer.operation, "create");
        assert!(w
            .delivery
            .pending(&w, "call", s.target_identity_id(), Some(s.invitation_id()))
            .is_ok());
        assert!(w
            .delivery
            .pending(&w, "call", s.target_identity_id(), Some("other"))
            .is_err());
    }
    // A retry at revision zero is still the original opening Invite.
    // Reclassifying it as an extension must never issue another fanout.
    assert!(matches!(
        w.execute(
            admission(&d, 1, false),
            request.clone(),
            || true,
            |_, _| panic!("reclassified opening")
        )
        .await,
        Err(Refusal::Conflict)
    ));
    assert!(matches!(
        w.execute(
            admission(&d, 1, true),
            request,
            || true,
            |_, _| panic!("second fanout")
        )
        .await,
        Ok(Outcome::Replay { revision: 0 })
    ));
    assert!(Arc::ptr_eq(&targets, &batch(&w, "create")));
    let target = targets.iter().find(|s| s.target.identity == "id2").unwrap();
    let mut signed = admission(&d, 2, false);
    let pending = w
        .delivery
        .pending(&w, "call", "id2", Some(target.invitation_id()))
        .unwrap();
    let mut foreign = admission(&d, 3, false);
    foreign.pending = Some(pending.clone());
    assert!(w
        .execute(
            foreign,
            req("cross", Some(0), reject()),
            || true,
            |_, _| panic!()
        )
        .await
        .is_err());
    signed.pending = Some(pending);
    assert!(w
        .execute(
            signed,
            req("decline", Some(0), reject()),
            || false,
            |_, _| panic!()
        )
        .await
        .is_err());
    assert!(targets.iter().all(|s| s.current()));
    let mut signed = admission(&d, 2, false);
    signed.pending = Some(
        w.delivery
            .pending(&w, "call", "id2", Some(target.invitation_id()))
            .unwrap(),
    );
    let command = req("decline", Some(0), reject());
    let (result, a, b, c) = tokio::join!(
        w.execute(signed, command.clone(), || true, |_, _| {}),
        settled(target),
        settled(target),
        settled(target)
    );
    assert!(matches!(result, Ok(Outcome::Applied { revision: 1, .. })));
    assert!(Arc::ptr_eq(&a, &b) && Arc::ptr_eq(&b, &c));
    assert!(Arc::ptr_eq(&a, &settled(target).await));
    assert!(matches!(
        a.as_ref(),
        Resolution::Decided(Action::Reject {
            reason_code: 603,
            ..
        })
    ));
    assert!(targets
        .iter()
        .filter(|s| s.target.identity != "id2")
        .all(|s| s.current()));
    assert!(w.delivery.pending(&w, "call", "id2", None).is_err());
    assert!(matches!(
        w.execute(admission(&d, 2, false), command, || true, |_, _| panic!())
            .await,
        Ok(Outcome::Replay { revision: 1 })
    ));
    assert!(w
        .execute(
            admission(&d, 2, false),
            req("decline", Some(0), accept()),
            || true,
            |_, _| panic!()
        )
        .await
        .is_err());
    assert_eq!(
        w.journal
            .read(|r| r.session_history(9, 11, 0, 32))
            .await
            .unwrap()
            .value
            .len(),
        2
    );
}

#[tokio::test]
async fn saved_invitation_does_not_grant_delivery_to_another_owner_epoch_or_recipient() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("a"));
    let other = writer(&tmp.path().join("b"));
    let d = room();
    for owner in [&w, &other] {
        owner.delivery.prepare();
        first(owner, &d).await;
    }
    let s = batch(&w, "create")
        .iter()
        .find(|s| s.target.identity == "id2")
        .unwrap()
        .clone();
    let frame = invitation_frame(&s).unwrap();
    let visible = || Visibility::Invite(s.clone());
    assert!(other.delivery.flight("id2", &frame, visible()).is_err());
    assert!(w.delivery.flight("id1", &frame, visible()).is_err());
    let flight = w.delivery.flight("id2", &frame, visible()).unwrap();
    assert!(w.delivery.flight("id2", &frame, visible()).is_err());
    assert!(w.delivery.read("id3", &frame).is_none());
    let read = w.delivery.read("id2", &frame).unwrap();
    let mut actor = connect_store::Actor {
        credential_id: "child".into(),
        identity_id: "id2".into(),
        scope: connect_store::Scope {
            operations: vec!["session.accept".into()],
            recipients: vec!["id1".into(), "id2".into()],
        },
        expires_at: i64::MAX,
    };
    let me = Some(("pid2", 1));
    assert!(read.allows(&actor, me));
    // The Store admitted another participant, another epoch, or no member.
    for other in [Some(("pid3", 1)), Some(("pid2", 2)), None] {
        assert!(!read.allows(&actor, other));
    }
    actor.scope.recipients = vec!["id2".into()];
    assert!(!read.allows(&actor, me));
    actor.scope.recipients = vec!["*".into()];
    actor.scope.operations = vec!["session.invite".into()];
    assert!(!read.allows(&actor, me));
    drop(flight);
    assert!(w.delivery.read("id2", &frame).is_none());
    w.delivery.withdraw(&d, &IdentityId::new("id2").unwrap());
    assert!(!read.current());
    assert!(matches!(settled(&s).await.as_ref(), Resolution::Withdrawn));
    assert!(w.delivery.pending(&w, "call", "id2", None).is_err());
    assert!(w.delivery.pending(&w, "call", "id3", None).is_ok());
    assert!(other.delivery.pending(&other, "call", "id2", None).is_ok());
    w.delivery.withdraw(&d, &IdentityId::new("id1").unwrap());
    assert!(batch(&w, "create").iter().all(|s| !s.current()));
}

#[tokio::test]
async fn cancellation_freezes_only_pending_recipients_and_survives_restart_without_resending() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("cancel");
    let w = writer(&path);
    let d = room();
    w.delivery.prepare();
    first(&w, &d).await;
    w.execute(
        admission(&d, 2, false),
        req("no", Some(0), reject()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let request = req("cancel", Some(1), cancel());
    let targets = batch(&w, "create");
    assert!(w
        .execute(
            admission(&d, 1, false),
            request.clone(),
            || false,
            |_, _| panic!()
        )
        .await
        .is_err());
    assert_eq!(targets.iter().filter(|s| s.current()).count(), 2);
    w.execute(admission(&d, 1, false), request, || true, |_, _| {})
        .await
        .unwrap();
    drop(w);
    let w = reopen(&path).await;
    w.recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    let restored = batch(&w, "create");
    for old in targets.iter() {
        let s = restored
            .iter()
            .find(|s| s.target.identity == old.target.identity)
            .unwrap();
        assert!(!Arc::ptr_eq(s, old));
        assert_eq!(s.decision_id(), old.decision_id());
        for target in [old, s] {
            match settled(target).await.as_ref() {
                Resolution::Decided(Action::Reject {
                    reason_code: 603, ..
                }) => assert_eq!(target.target.identity, "id2"),
                Resolution::Cancelled { by, code, reason } => {
                    assert_ne!(target.target.identity, "id2");
                    assert_eq!(by.identity, "id1");
                    assert_eq!((*code, reason.as_str()), (487, "withdrawn"));
                }
                _ => panic!("different original resolution"),
            }
        }
        assert!(w
            .delivery
            .pending(&w, "call", s.target_identity_id(), None)
            .is_err());
    }
    assert_eq!(
        w.journal
            .read(|r| r.session_history(9, 11, 0, 32))
            .await
            .unwrap()
            .value
            .len(),
        3
    );
}

#[tokio::test]
async fn signed_reply_matches_the_exact_original_after_rejection_and_reinvitation() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("reinvite");
    let d = room();
    let w = writer(&path);
    w.delivery.prepare();
    first(&w, &d).await;
    let original = batch(&w, "create");
    let source = original
        .iter()
        .find(|s| s.target.identity == "id2")
        .unwrap();
    let pending = w
        .delivery
        .pending(&w, "call", "id2", Some(source.invitation_id()))
        .unwrap();
    let mut signed = admission(&d, 2, false);
    signed.pending = Some(pending.clone());
    let first_answer = req("first-decline", Some(0), reject());
    w.execute(signed, first_answer.clone(), || true, |_, _| {})
        .await
        .unwrap();
    let receipt = w.views.operation("id2", "first-decline").unwrap();
    assert_eq!(
        receipt.record_id,
        projection::record_id("tenant", "id2", "first-decline")
    );
    assert!(w.views.operation("id1", "first-decline").is_none());
    let mut replay = admission(&d, 2, false);
    replay.pending = Some(pending.clone());
    assert!(matches!(
        w.execute(replay, first_answer, || true, |_, _| panic!())
            .await,
        Ok(Outcome::Replay { revision: 1 })
    ));
    w.execute(
        admission(&d, 3, false),
        req("join", Some(1), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let request = req("again", Some(2), invite(&["id2"]));
    assert!(w
        .execute(
            admission(&d, 1, false),
            request.clone(),
            || false,
            |_, _| panic!()
        )
        .await
        .is_err());
    assert!(w
        .delivery
        .batch("call", &projection::record_id("tenant", "id1", "again"))
        .is_none());
    assert!(w.delivery.pending(&w, "call", "id2", None).is_err());
    w.execute(admission(&d, 1, false), request, || true, |_, _| {})
        .await
        .unwrap();
    let next = batch(&w, "again");
    assert_eq!(next.len(), 1);
    assert_eq!(source.target.epoch, next[0].target.epoch);
    assert_ne!(source.decision_id(), next[0].decision_id());
    assert!(w
        .delivery
        .pending(&w, "call", "id2", Some(source.invitation_id()))
        .is_err());
    let mut stale = admission(&d, 2, false);
    stale.pending = Some(pending);
    assert!(w
        .execute(
            stale,
            req("late", Some(3), accept()),
            || true,
            |_, _| panic!()
        )
        .await
        .is_err());
    assert!(next[0].current());
    assert!(w.views.operation("id2", "late").is_none());
    assert_eq!(w.views.operation("id2", "first-decline").unwrap(), receipt);
    drop(w);
    assert!(matches!(
        settled(&next[0]).await.as_ref(),
        Resolution::Withdrawn
    ));
    let reopened = reopen(&path).await;
    reopened
        .recover(d, SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert_eq!(
        reopened.views.operation("id2", "first-decline").unwrap(),
        receipt
    );
    assert!(reopened
        .delivery
        .pending(&reopened, "call", "id2", Some(next[0].invitation_id()))
        .is_ok());
    assert!(reopened
        .delivery
        .pending(&reopened, "call", "id2", Some(source.invitation_id()))
        .is_err());
}

#[tokio::test]
async fn expired_spoofed_stale_and_withdrawn_decisions_have_no_receipt_or_audience() {
    for action in [accept(), reject(), cancel()] {
        let tmp = tempfile::tempdir().unwrap();
        let w = writer(&tmp.path().join("refused"));
        let d = room();
        w.delivery.prepare();
        first(&w, &d).await;
        let id = if matches!(&action, Action::Cancel { .. }) {
            1
        } else {
            2
        };
        let original = req("attempt", Some(0), action);
        for cause in ["expired", "wrong-member", "stale", "withdrawn", "foreign"] {
            let mut request = original.clone();
            let mut a = admission(&d, id, false);
            match cause {
                "expired" => a.deadline = 0,
                "wrong-member" => request.by_participant = Some("pid4".into()),
                "stale" => request.expected_revision = Some(7),
                "foreign" => request.conversation_id = "different".into(),
                _ => (),
            }
            assert!(w
                .execute(a, request, move || cause != "withdrawn", |_, _| panic!())
                .await
                .is_err());
            assert!(w.views.operation(&member(id).identity, "attempt").is_none());
            assert!(batch(&w, "create").iter().all(|s| s.current()));
            assert_eq!(
                w.runtime
                    .read_membership(slot(&w), |m| m.revision())
                    .unwrap(),
                0
            );
        }
        let outcome = w
            .execute(admission(&d, id, false), original, || true, |_, _| {})
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            Outcome::Applied {
                revision: 1,
                seq: 2,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn failed_invitation_issues_nothing_and_large_fanout_replays_without_replacing_waiters() {
    // Match production's Session and projection budgets on both sides of
    // restart. The largest opening includes the issuer and 49 invitees.
    let configure = |mut w: Writer| {
        let limits = connect_protocol::Limits {
            participants: 50,
            ..Default::default()
        };
        w.limits.participants = limits.participants;
        w.views.set_limits(&limits);
        w
    };
    for n in [1, 3, 49] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("many");
        let w = configure(writer(&path));
        w.delivery.prepare();
        let d = Arc::new(
            Directory::new(
                TenantId::new("tenant").unwrap(),
                9,
                ConversationId::new("room").unwrap(),
                11,
                IdentityId::new("id1").unwrap(),
                0,
                (1..=n + 1).map(member).collect(),
            )
            .unwrap(),
        );
        let names = (2..=n + 1).map(|i| member(i).identity).collect::<Vec<_>>();
        let request = req(
            "fanout",
            None,
            invite(&names.iter().map(String::as_str).collect::<Vec<_>>()),
        );
        let id = projection::record_id("tenant", "id1", "fanout");
        let checks = Arc::new(AtomicUsize::new(0));
        let issue = |allowed: bool| {
            let checks = checks.clone();
            w.execute(
                admission(&d, 1, true),
                request.clone(),
                move || {
                    checks.fetch_add(1, Ordering::AcqRel);
                    allowed
                },
                |_, _| {},
            )
        };
        assert!(matches!(issue(false).await, Err(Refusal::Forbidden)));
        assert_eq!(checks.load(Ordering::Acquire), 1);
        assert!(w.delivery.batch("call", &id).is_none());
        assert!(w.views.operation("id1", "fanout").is_none());
        assert!(w
            .journal
            .read(|r| r.session_history(9, 11, 0, 32))
            .await
            .unwrap()
            .value
            .is_empty());
        let Outcome::Applied { cost, seq, .. } = issue(true).await.unwrap() else {
            panic!()
        };
        assert_eq!(checks.load(Ordering::Acquire), 2);
        assert_eq!(seq, 1);
        assert!(cost.data_statements() <= 2);
        let targets = batch(&w, "fanout");
        assert_eq!(targets.len(), n as usize);
        let original = w.views.operation("id1", "fanout").unwrap();
        assert_eq!(original.record_id, id);
        assert_eq!(original.session_id.as_deref(), Some("call"));
        assert!(matches!(
            w.execute(
                admission(&d, 1, true),
                request.clone(),
                || true,
                |_, _| panic!()
            )
            .await,
            Ok(Outcome::Replay { revision: 0 })
        ));
        assert!(Arc::ptr_eq(&targets, &batch(&w, "fanout")));
        assert_eq!(
            w.journal
                .read(|r| r.session_history(9, 11, 0, 32))
                .await
                .unwrap()
                .value
                .len(),
            1
        );
        drop(w);
        let w = configure(reopen(&path).await);
        w.recover(d, SessionId::new("call").unwrap(), 101, || true)
            .await
            .unwrap();
        let current = batch(&w, "fanout");
        assert_eq!(current.len(), targets.len());
        for (old, new) in targets.iter().zip(current.iter()) {
            assert_eq!(new.target, old.target);
            assert_eq!(new.invitation_id(), old.invitation_id());
            assert_eq!(new.decision_id(), old.decision_id());
            assert!(!old.current() && new.current());
            assert!(w
                .delivery
                .pending(
                    &w,
                    "call",
                    new.target_identity_id(),
                    Some(new.invitation_id())
                )
                .is_ok());
        }
        assert_eq!(w.views.operation("id1", "fanout").unwrap(), original);
    }
}

/// Queue one frame for `id{i}`, withdraw `gone`, then make the single
/// delivery decision a route makes. Returns whether the frame may be sent.
fn told(
    w: &Writer,
    d: &Arc<Directory>,
    i: i64,
    frame: &rvoip_uctp::v2::Envelope,
    visibility: Visibility,
    gone: &[i64],
) -> bool {
    let recipient = member(i);
    let _flight = w
        .delivery
        .flight(&recipient.identity, frame, visibility)
        .unwrap();
    for left in gone {
        // What a live withdrawal does before its journal receipt.
        d.revoked.write().unwrap().insert(member(*left).identity);
        d.generation.fetch_add(1, MemoryOrder::AcqRel);
    }
    let actor = connect_store::Actor {
        credential_id: "child".into(),
        identity_id: recipient.identity.clone(),
        scope: connect_store::Scope {
            operations: vec!["*".into()],
            recipients: vec!["*".into()],
        },
        expires_at: i64::MAX,
    };
    let sent = w
        .delivery
        .read(&recipient.identity, frame)
        .is_some_and(|read| {
            // The Store is asked only about members this frame depends on.
            assert!(gone
                .iter()
                .all(|left| !read.identities().contains(&member(*left).identity)));
            read.allows(
                &actor,
                Some((recipient.participant.as_str(), recipient.epoch)),
            )
        });
    d.revoked.write().unwrap().clear();
    sent
}

/// One withdrawn member never withholds a settled fact from the others, for
/// every kind of frame that shares this check, and is itself told nothing.
#[tokio::test]
async fn one_withdrawn_member_withholds_no_frame_from_the_others() {
    let tmp = tempfile::tempdir().unwrap();
    let d = room();
    let w = writer(&tmp.path().join("invite"));
    w.delivery.prepare();
    first(&w, &d).await;
    let targets = batch(&w, "create");
    let source = |i: i64| {
        targets
            .iter()
            .find(|s| s.target.identity == member(i).identity)
            .unwrap()
            .clone()
    };
    let frame = |i: i64| invitation_frame(&source(i)).unwrap();
    // An open invitation depends on its issuer and its target alone.
    let invite = |i: i64| Visibility::Invite(source(i));
    assert!(told(&w, &d, 2, &frame(2), invite(2), &[3]));
    assert!(!told(&w, &d, 2, &frame(2), invite(2), &[2]));
    assert!(!told(&w, &d, 2, &frame(2), invite(2), &[1]));
    // An issuer that returned under a later epoch no longer holds the offer.
    let mut roster: Vec<_> = (1..=4).map(member).collect();
    roster[0].epoch += 1;
    let later = Arc::new(
        Directory::new(
            TenantId::new("tenant").unwrap(),
            9,
            ConversationId::new("room").unwrap(),
            11,
            IdentityId::new("id1").unwrap(),
            0,
            roster,
        )
        .unwrap(),
    );
    w.delivery.rebind(&later).unwrap();
    assert!(!told(&w, &later, 2, &frame(2), invite(2), &[]));
    w.delivery.rebind(&d).unwrap();
    assert!(told(&w, &d, 2, &frame(2), invite(2), &[]));
    // A decision reaches the issuer after the target that made it has gone.
    w.execute(
        admission(&d, 2, false),
        req("no", Some(0), reject()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let relay = || Visibility::Relay(source(2));
    assert!(told(&w, &d, 1, &frame(2), relay(), &[2, 3]));
    assert!(!told(&w, &d, 1, &frame(2), relay(), &[1]));
    // A cancellation reaches the remaining targets after the canceller left.
    w.execute(
        admission(&d, 1, false),
        req("cancel", Some(1), cancel()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let cancelled = || Visibility::Cancel(source(3));
    assert!(told(&w, &d, 3, &frame(3), cancelled(), &[1, 4]));
    assert!(!told(&w, &d, 3, &frame(3), cancelled(), &[3]));
}

#[tokio::test]
async fn one_withdrawn_member_withholds_no_session_event_from_the_others() {
    use crate::canonical_session_lifecycle::{ended_hint, participant_hint, started_hint};
    use connect_protocol::events::{
        JournalData, SessionEnded, SessionJoinedParticipant, SessionParticipantJoined,
        SessionParticipantLeft, SessionStarted,
    };
    let tmp = tempfile::tempdir().unwrap();
    let d = room();
    let w = writer(&tmp.path().join("events"));
    w.delivery.prepare();
    first(&w, &d).await;
    let session = w.views.session("call").unwrap();
    let left = member(3);
    for data in [
        JournalData::SessionStarted(SessionStarted {
            session: session.clone(),
            started_at: 1,
            participants_present: vec!["pid1".into(), "pid2".into(), "pid3".into()],
            active_connections: Vec::new(),
            negotiated_capabilities: json!({}),
        }),
        JournalData::SessionParticipantJoined(SessionParticipantJoined {
            fact_id: "joined".into(),
            session: session.clone(),
            membership_epoch: left.epoch,
            participant: SessionJoinedParticipant {
                participant_id: left.participant.clone(),
                identity_id: left.identity.clone(),
                kind: left.kind.clone(),
                role: left.role.clone(),
                display_name: "Guest".into(),
                joined_at: 1,
            },
            via_connection: "device".into(),
        }),
        JournalData::SessionParticipantLeft(SessionParticipantLeft {
            fact_id: "left".into(),
            session: session.clone(),
            participant_id: left.participant.clone(),
            membership_epoch: left.epoch,
            left_at: 1,
            reason: "left".into(),
        }),
        JournalData::SessionEnded(SessionEnded {
            session: session.clone(),
            by_participant: Some("pid1".into()),
            by_membership_epoch: Some(1),
            reason_code: 200,
            reason: "finished".into(),
            ended_at: 1,
        }),
    ] {
        let frame = match &data {
            JournalData::SessionStarted(v) => started_hint(v, None),
            JournalData::SessionEnded(v) => ended_hint(v, None),
            other => participant_hint(other, None),
        }
        .unwrap();
        let event: delivery::Published = serde_json::from_value(json!({
            "members": [member(1), member(2), member(3)], "terminal": false, "data": data,
        }))
        .unwrap();
        w.delivery.remember_for_test("call", &event);
        let event = Arc::new(event);
        let shown = || Visibility::Lifecycle(event.clone());
        let kind = frame.kind();
        for i in [1, 2] {
            assert!(told(&w, &d, i, &frame, shown(), &[3]), "{kind} to id{i}");
        }
        assert!(!told(&w, &d, 3, &frame, shown(), &[3]), "{kind} to id3");
        // A directory whose withdrawal could not be propagated tells no one.
        d.propagation_failed.store(true, MemoryOrder::Release);
        assert!(
            !told(&w, &d, 1, &frame, shown(), &[]),
            "{kind} unpropagated"
        );
        d.propagation_failed.store(false, MemoryOrder::Release);
    }
}
