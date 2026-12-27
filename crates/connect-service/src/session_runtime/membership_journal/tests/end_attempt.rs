//! Physical termination consumes the original exactly once across both appends.
use super::*;
use connect_durable::session_journal::Entry;

async fn prepared(w: &Writer, d: &Arc<Directory>) -> (MembershipStamp, Fact) {
    first(w, d).await;
    w.execute(
        admission(d, 2, false),
        req("accept", Some(0), accept()),
        || true,
        |_, _| {},
    )
    .await
    .unwrap();
    let command = req(
        "finish",
        Some(1),
        Action::End {
            reason_code: 0,
            reason: "room closed".into(),
        },
    );
    let mut grant = admission(d, 1, false);
    grant.record_retention = Some(Default::default());
    let Stage::Append(_, stamp, mut fact, _, _) =
        w.turn().stage(&w.runtime, grant, command, Some(w)).unwrap()
    else {
        panic!("expected a newly staged command")
    };
    fact.deliveries.sort_unstable_by_key(|d| d.recipient_k);
    (stamp, fact)
}

#[tokio::test]
async fn withdrawal_before_issue_leaves_no_attempt_or_permission_to_settle() {
    let tmp = tempfile::tempdir().unwrap();
    let w = writer(&tmp.path().join("revoked.sqlite"));
    let (stamp, mut fact) = prepared(&w, &room()).await;
    assert!(end_attempt::issue(
        &w.journal,
        &fact,
        &stamp,
        w.clock,
        end_attempt::Release::Core,
        || false
    )
    .await
    .is_err());
    assert!(stamp.end_issue().is_none());
    assert!(end_attempt::settle(&w.journal, &mut fact, &stamp).is_err());
    assert!(w
        .journal
        .read(|r| r.session_result(9, 1, "finish"))
        .await
        .unwrap()
        .value
        .is_none());
}

#[tokio::test]
async fn issued_end_without_a_join_stays_fenced_across_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("interrupted.sqlite");
    let w = writer(&path);
    let (stamp, fact) = prepared(&w, &room()).await;
    let issue = end_attempt::issue(
        &w.journal,
        &fact,
        &stamp,
        w.clock,
        end_attempt::Release::Legs(vec![end_attempt::Leg {
            owner: "sip".into(),
            id: "leg-1".into(),
        }]),
        || true,
    )
    .await
    .unwrap();
    assert_eq!(issue.data_statements(), 1);
    let tail = w
        .journal
        .read(|r| r.session_recovery(2, 8))
        .await
        .unwrap()
        .value;
    assert_eq!(tail.len(), 2);
    assert!(matches!(tail[0].fact.phase, Phase::Admission { .. }));
    assert!(matches!(
        tail[1].fact.phase,
        Phase::Attempt { original_seq: 3 }
    ));
    assert!(tail.iter().all(|r| r.fact.deliveries.is_empty()));
    drop(w);
    let mut restored = writer(&path);
    restored.catalog = Arc::new(Catalog::load(&restored.journal).await.unwrap());
    assert!(restored.end_unresolved(9, 101));
    assert!(!restored.end_unresolved(9, 102));
    let d = room();
    let slot = restored
        .recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert!(restored
        .runtime
        .read(slot, |s| s.fenced_for_end()
            && !s.can_release()
            && !s.awaiting_terminal_commit())
        .unwrap());
    let body: Body = serde_json::from_slice(&fact.body).unwrap();
    assert!(matches!(
        restored
            .execute(
                admission(&d, 1, false),
                body.request,
                || true,
                |_, _| panic!("reissued")
            )
            .await,
        Err(Refusal::Unavailable)
    ));
    assert!(restored
        .journal
        .read(|r| r.session_recovery(4, 8))
        .await
        .unwrap()
        .value
        .is_empty());
}

async fn interrupted(path: &std::path::Path, release: end_attempt::Release) {
    let w = writer(path);
    let (stamp, fact) = prepared(&w, &room()).await;
    end_attempt::issue(&w.journal, &fact, &stamp, w.clock, release, || true)
        .await
        .unwrap();
}

async fn recovered_tail(path: &std::path::Path) -> Vec<connect_durable::session_journal::Entry> {
    let w = writer(path);
    w.journal
        .read(|r| r.session_recovery(2, 8))
        .await
        .unwrap()
        .value
}

#[tokio::test]
async fn a_restart_settles_an_interrupted_core_end_once_without_dispatch() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("core.sqlite");
    interrupted(&path, end_attempt::Release::Core).await;
    for _ in 0..2 {
        let mut restored = writer(&path);
        restored.catalog = Arc::new(Catalog::load(&restored.journal).await.unwrap());
        assert!(!restored.end_unresolved(9, 101));
        let tail = recovered_tail(&path).await;
        assert_eq!(tail.len(), 3, "exactly one recovered Settlement");
        assert_eq!(
            tail[2].fact.phase,
            Phase::Settlement {
                original_seq: 3,
                attempt_seq: 4,
                terminal: true
            }
        );
        // The frozen audience comes from the signed attempt, not a roster.
        assert!(!tail[2].fact.deliveries.is_empty());
    }
}

#[tokio::test]
async fn an_external_leg_settles_only_after_its_absence_is_proven() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("leg.sqlite");
    let leg = end_attempt::Leg {
        owner: "sip".into(),
        id: "leg-1".into(),
    };
    interrupted(&path, end_attempt::Release::Legs(vec![leg.clone()])).await;
    let w = writer(&path);
    let held = Catalog::load_installed_with(&w.journal, 64, &|_| false)
        .await
        .unwrap();
    assert!(held.ends.unresolved(9, 101));
    assert_eq!(recovered_tail(&path).await.len(), 2);
    let seen = std::sync::Mutex::new(Vec::new());
    let released = Catalog::load_installed_with(&w.journal, 64, &|legs| {
        seen.lock().unwrap().extend_from_slice(legs);
        true
    })
    .await
    .unwrap();
    assert_eq!(*seen.lock().unwrap(), vec![leg]);
    assert!(!released.ends.unresolved(9, 101));
    let tail = recovered_tail(&path).await;
    assert_eq!(tail.len(), 3);
    assert!(matches!(
        tail[2].fact.phase,
        Phase::Settlement { terminal: true, .. }
    ));
}

#[tokio::test]
async fn an_owner_that_cannot_answer_leaves_an_external_leg_fenced() {
    use end_attempt::Holder::{Absent, Present, Unknown};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("unknown.sqlite");
    let legs = ["leg-1", "leg-2"].map(|id| end_attempt::Leg {
        owner: "sip".into(),
        id: id.into(),
    });
    interrupted(&path, end_attempt::Release::Legs(legs.to_vec())).await;
    let w = writer(&path);
    let load = |answers: [end_attempt::Holder; 2]| {
        let journal = w.journal.clone();
        async move {
            Catalog::load_installed_with(&journal, 64, &|legs| {
                end_attempt::proven_absent(legs, &|leg| answers[usize::from(leg.id == "leg-2")])
            })
            .await
            .unwrap()
        }
    };
    for answers in [
        [Unknown, Unknown],
        [Absent, Unknown],
        [Unknown, Absent],
        [Absent, Present],
    ] {
        assert!(load(answers).await.ends.unresolved(9, 101), "{answers:?}");
        assert_eq!(recovered_tail(&path).await.len(), 2, "{answers:?}");
    }
    // Production has no owner adapter yet, so every owner answers unknown.
    let production = Catalog::load_installed(&w.journal, 64).await.unwrap();
    assert!(production.ends.unresolved(9, 101));
    assert_eq!(recovered_tail(&path).await.len(), 2);
    assert!(!load([Absent, Absent]).await.ends.unresolved(9, 101));
    assert_eq!(recovered_tail(&path).await.len(), 3);
}

#[tokio::test]
async fn a_recipient_withdrawn_after_issue_stays_in_the_frozen_settlement_audience() {
    use connect_session_runtime::membership::RevocationCause;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("withdrawn.sqlite");
    let w = writer(&path);
    let d = room();
    let (stamp, fact) = prepared(&w, &d).await;
    assert!(fact.deliveries.iter().any(|x| x.recipient_k == 2));
    end_attempt::issue(
        &w.journal,
        &fact,
        &stamp,
        w.clock,
        end_attempt::Release::Core,
        || true,
    )
    .await
    .unwrap();
    // Someone invited who tries to join after the issue is not admitted,
    // so nobody can be added to the audience after it was signed.
    let late = w
        .execute(
            admission(&d, 3, false),
            req("late-join", Some(1), accept()),
            || true,
            |_, _| {},
        )
        .await;
    assert!(late.is_err(), "a late join was admitted after the issue");
    let withdrawn = w
        .withdraw(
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
        .await;
    assert_eq!(withdrawn, Ok(()), "the withdrawal itself");
    drop(w);
    let restored = writer(&path);
    Catalog::load(&restored.journal).await.unwrap();
    let tail = recovered_tail(&path).await;
    let settlement = tail
        .iter()
        .find(|e| matches!(e.fact.phase, Phase::Settlement { terminal: true, .. }))
        .expect("one recovered Settlement");
    // OPS-005: the Settlement carries the audience signed at issue, never a
    // recovered roster. Whether a withdrawn recipient can still read it is a
    // question for the authorized read path, tested at the server.
    let recipients = |deliveries: &[connect_durable::session_journal::Delivery]| {
        deliveries.iter().map(|x| x.recipient_k).collect::<Vec<_>>()
    };
    let audience = recipients(&settlement.fact.deliveries);
    // Exactly the signed audience: nobody dropped, nobody added.
    assert_eq!(audience, recipients(&fact.deliveries), "frozen audience");
    assert!(audience.contains(&2), "{audience:?}");
}

#[tokio::test]
async fn exact_end_proof_rejects_crossed_attempt_swapped_audience_and_duplicate_settlement() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("joined.sqlite");
    let w = writer(&path);
    let (stamp, mut fact) = prepared(&w, &room()).await;
    end_attempt::issue(
        &w.journal,
        &fact,
        &stamp,
        w.clock,
        end_attempt::Release::Core,
        || true,
    )
    .await
    .unwrap();
    let raw = fact.clone();
    let entries = w
        .journal
        .read(|r| r.session_recovery(2, 2))
        .await
        .unwrap()
        .value;
    let mut fold = end_attempt::Fold::default();
    let installation = w.journal.installation_id();
    let observe = |fold: &mut end_attempt::Fold, entry: &mut Entry| {
        fold.observe(entry, w.journal.ids(), &installation)
    };
    assert!(observe(&mut fold, &mut entries[0].clone()).unwrap());
    assert!(fold.complete().is_err());
    assert!(fold
        .clone()
        .observe(&mut entries[1].clone(), w.journal.ids(), &[0; 16])
        .is_err());
    assert!(observe(&mut fold, &mut entries[1].clone()).unwrap());
    end_attempt::settle(&w.journal, &mut fact, &stamp).unwrap();
    let entry = Entry {
        seq: 5,
        fact: fact.clone(),
    };
    let mut crossed = entry.clone();
    crossed.fact.phase = Phase::Settlement {
        original_seq: 3,
        attempt_seq: 5,
        terminal: true,
    };
    assert!(observe(&mut fold, &mut crossed).is_err());
    let mut changed = entry.clone();
    changed.fact.deliveries[0].membership_epoch = Some(42);
    assert!(observe(&mut fold, &mut changed).is_err());
    let mut unsigned = entry.clone();
    unsigned.fact.body.clone_from(&raw.body);
    assert!(observe(&mut fold, &mut unsigned).is_err());
    let mut wide = entry.clone();
    wide.fact.deliveries[0].recipient_k = (1_i64 << 53) + 1;
    assert!(observe(&mut fold, &mut wide).is_err());
    let mut verified = entry.clone();
    assert!(!observe(&mut fold, &mut verified).unwrap());
    assert_eq!(verified.fact, raw);
    assert!(observe(&mut fold, &mut entry.clone()).is_err());
    let done = w
        .journal
        .write(move |tx| tx.append_session_facts(&[fact]))
        .await
        .unwrap();
    assert_eq!(done.cost.data_statements(), 2);
    assert!(!Catalog::load(&w.journal)
        .await
        .unwrap()
        .ends
        .unresolved(9, 101));
    drop(w);
    let restored = writer(&path);
    restored
        .recover(room(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    assert_eq!(restored.views.session("call").unwrap().state, "ended");
}

#[tokio::test]
async fn a_tampered_attempt_audience_or_release_class_fails_recovery() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("tampered.sqlite");
    interrupted(&path, end_attempt::Release::Core).await;
    let w = writer(&path);
    let entries = w
        .journal
        .read(|r| r.session_recovery(2, 2))
        .await
        .unwrap()
        .value;
    let installation = w.journal.installation_id();
    let mut fold = end_attempt::Fold::default();
    assert!(fold
        .observe(&mut entries[0].clone(), w.journal.ids(), &installation)
        .unwrap());
    let tamper = |edit: &dyn Fn(&mut serde_json::Value)| {
        let mut entry = entries[1].clone();
        let mut body: serde_json::Value = serde_json::from_slice(&entry.fact.body).unwrap();
        edit(&mut body);
        entry.fact.body = serde_json::to_vec(&body).unwrap();
        entry
    };
    let audience = tamper(&|b| {
        b["deliveries"][0]["membership_epoch"] = serde_json::json!(42);
    });
    let dropped = tamper(&|b| b["deliveries"] = serde_json::json!([]));
    let class = tamper(&|b| {
        b["release"] = serde_json::json!({"legs": [{"owner": "sip", "id": "x"}]});
    });
    for mut bad in [audience, dropped, class] {
        assert!(fold
            .clone()
            .observe(&mut bad, w.journal.ids(), &installation)
            .is_err());
    }
    // The untouched attempt still verifies against the same fold.
    assert!(fold
        .observe(&mut entries[1].clone(), w.journal.ids(), &installation)
        .unwrap());
}

#[tokio::test]
async fn no_device_attaches_once_an_end_is_reserved() {
    use connect_session_runtime::{ConnectionId, MoveError, SessionKey};
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("attach-fence.sqlite");
    let w = writer(&path);
    let d = room();
    let (stamp, _) = prepared(&w, &d).await;
    let key = SessionKey {
        tenant: d.tenant.clone(),
        session: SessionId::new("call").unwrap(),
    };
    let slot = w.runtime.resolve(&key).unwrap();
    let actor = admission(&d, 1, false).actor;
    let now = super::super::tick(w.clock);
    let (before, reserved, after) = w
        .runtime
        .turn(slot, now, |s| {
            let who = s.permits().next().map(|(p, _)| p.clone()).unwrap();
            let before = s.attach(ConnectionId::new("dev-a").unwrap(), who.clone());
            let reserved = s.reserve_staged_end(&stamp, &actor, Some(1)).is_ok();
            let after = s.attach(ConnectionId::new("dev-b").unwrap(), who);
            (before, reserved, after)
        })
        .unwrap();
    assert!(before.is_ok(), "a device attaches before the end");
    assert!(reserved);
    // The holders read in the reserving turn stay the complete set.
    assert_eq!(after, Err(MoveError::NotPermitted));
}
