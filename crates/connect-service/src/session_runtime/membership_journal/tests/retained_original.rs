//! Keep the actual 1,024-entry owner window, then retry an evicted update
//! against its immutable status response before and after a verified reopen.
use super::*;
use connect_protocol::transitions::OperationRecord;

const WINDOW: u64 = 1024;

fn update(n: u64) -> Request {
    req(
        &format!("role-{n}"),
        Some(n),
        Action::Role {
            participant_id: "pid2".into(),
            role: if n % 2 == 1 {
                "observer"
            } else {
                "participant"
            }
            .into(),
        },
    )
}

async fn check(w: &Writer, d: &Arc<Directory>, expected: &OperationRecord) {
    let actor = admission(d, 1, false).actor;
    let request = update(1);
    let op = &request.operation_id;
    assert_eq!(
        w.views.authorized_operation(d, &actor, op).unwrap(),
        *expected
    );
    let checks = Arc::new(AtomicUsize::new(0));
    let counter = checks.clone();
    assert!(matches!(
        w.execute(
            admission(d, 1, false),
            request.clone(),
            move || counter.fetch_add(1, Ordering::AcqRel) == 0,
            |_, _| panic!("a replay cannot publish")
        )
        .await,
        Ok(Outcome::Replay { revision: 2 })
    ));
    assert_eq!(checks.load(Ordering::Acquire), 1);
    let (answer, current) = w.views.result(d, 101, &actor, op).unwrap();
    assert_eq!(&answer, expected);
    let original = projection::control(&answer).unwrap().session;
    assert!(original.is_main && current.session.is_main);
    assert_eq!(original.topology_revision, 2);
    assert_eq!(current.session.topology_revision, WINDOW + 2);
    let mut changed = request.clone();
    changed.action = update(2).action;
    assert!(matches!(
        w.execute(
            admission(d, 1, false),
            changed.clone(),
            || false,
            |_, _| panic!("a revoked conflict cannot publish")
        )
        .await,
        Err(Refusal::Forbidden)
    ));
    assert!(matches!(
        w.execute(admission(d, 1, false), changed, || true, |_, _| panic!())
            .await,
        Err(Refusal::Conflict)
    ));
    assert!(matches!(
        w.execute(admission(d, 1, false), request, || false, |_, _| panic!())
            .await,
        Err(Refusal::Forbidden)
    ));
    let (original, extra) = w
        .journal
        .read(|r| {
            Ok((
                r.session_original(9, 1, "role-1")?,
                r.session_recovery(WINDOW as i64 + 3, 1)?,
            ))
        })
        .await
        .unwrap()
        .value;
    assert_eq!(original.unwrap().seq, 3);
    assert!(extra.is_empty());
}

#[tokio::test]
async fn evicted_update_preserves_exact_receipt_intent_and_current_authority_on_reopen() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("retained.sqlite");
    let mut w = writer(&path);
    w.limits.originals = WINDOW as usize;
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
    for n in 1..=WINDOW + 1 {
        let outcome = w
            .execute(admission(&d, 1, false), update(n), || true, |_, _| {})
            .await
            .unwrap();
        assert!(matches!(outcome, Outcome::Applied { revision, seq, cost }
            if revision == n + 1 && seq == n as i64 + 2 && cost.data_statements() == 2));
    }
    let actor = admission(&d, 1, false).actor;
    let saved = w.views.authorized_operation(&d, &actor, "role-1").unwrap();
    check(&w, &d, &saved).await;
    drop((w, d));
    let mut w = writer(&path);
    w.limits.originals = WINDOW as usize;
    // Mirror installation startup. Main selection follows the ordered
    // openings across the whole journal, independent of hydration order.
    w.catalog = Arc::new(Catalog::load(&w.journal).await.unwrap());
    w.views.seed(&w.catalog);
    let d = room();
    w.recover(d.clone(), SessionId::new("call").unwrap(), 101, || true)
        .await
        .unwrap();
    check(&w, &d, &saved).await;
}

/// Exercise credential admission, projection and status on the installed
/// service. The lower-level test above separately checks the shard window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn installed_service_retains_the_first_update_for_get_and_retry_after_a_full_window() {
    use crate::{session_runtime::durable_open::TestStore, Service};
    use connect_durable::session_journal::{Phase, SUBJECT_CREDENTIAL_GRANT};
    use connect_protocol::transitions::OperationAction;
    use connect_store::{PeerOperationClaim, Scope};

    let tmp = tempfile::tempdir().unwrap();
    let world = TestStore::create(&tmp.path().join("status.sqlite"));
    let service = Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let room = world
        .store
        .runtime_session_directory(&world.conversation)
        .unwrap();
    let guest = room
        .members
        .iter()
        .find(|p| p.member.identity_id != world.owner)
        .unwrap();
    let peer = guest.member.participant_id.clone();
    let reply = world
        .store
        .issue(
            &guest.member.identity_id,
            Scope::operator(),
            chrono::Utc::now().timestamp() + 3600,
        )
        .unwrap()
        .id;
    // The guest's private grant precedes the invite in this shared journal.
    let setup = service
        .canonical_runtime
        .get()
        .unwrap()
        .durable
        .read(|r| r.session_recovery(0, 4))
        .await
        .unwrap()
        .value;
    let setup = TestStore::after_assignments(&setup);
    assert_eq!(setup.len(), 1);
    let grant = &setup[0].fact;
    assert_eq!(grant.subject_kind, SUBJECT_CREDENTIAL_GRANT);
    assert_eq!(
        (grant.tenant_k, grant.actor_k, grant.revision),
        (room.tenant_k, guest.principal_k, Some(1))
    );
    assert!(grant.conversation_k.is_none() && grant.session_k.is_none());
    assert!(grant.deliveries.is_empty());
    assert!(matches!(&grant.phase, Phase::Immediate { mutation_id, .. }
        if mutation_id == &format!("grant_1_{reply}")));
    // Invite and join, followed by one update beyond the retained window.
    let expected_last = setup[0].seq + 2 + (WINDOW as i64 + 1);
    let invite = Request {
        operation_id: "invite".into(),
        conversation_id: world.conversation.clone(),
        session_id: "window-session".into(),
        by_participant: None,
        expected_revision: None,
        action: Action::Invite {
            participants: vec![peer.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: serde_json::json!({"audio":["opus"]}),
        },
    };
    service
        .runtime_session_command(world.key.clone(), invite.clone(), None, None, || true)
        .await
        .unwrap();
    service
        .runtime_session_command(
            reply,
            Request {
                operation_id: "join".into(),
                action: accept(),
                expected_revision: Some(0),
                ..invite.clone()
            },
            None,
            None,
            || true,
        )
        .await
        .unwrap();
    let change = |n| {
        let mut request = update(n);
        request.conversation_id = invite.conversation_id.clone();
        request.session_id = invite.session_id.clone();
        request.by_participant = None;
        let Action::Role { participant_id, .. } = &mut request.action else {
            unreachable!()
        };
        *participant_id = peer.clone();
        request
    };
    let (first, _) = service
        .runtime_session_command(world.key.clone(), change(1), None, None, || true)
        .await
        .unwrap();
    for n in 2..=WINDOW + 1 {
        service
            .runtime_session_command(world.key.clone(), change(n), None, None, || true)
            .await
            .unwrap();
    }
    let get = PeerOperationClaim {
        action: OperationAction::Get {
            operation_id: change(1).operation_id,
        },
        conversation_id: Some(invite.conversation_id.clone()),
        session_id: Some(invite.session_id.clone()),
        connection_id: None,
    };
    let mut world = world;
    let mut service = service;
    for restart in [false, true] {
        if restart {
            service.drain_canonical_runtime().await.unwrap();
            drop(service);
            world = world.reopen();
            service = Service::new(world.store.clone());
            service.install_canonical_runtime().unwrap();
            service.activate_session_journal().await.unwrap();
        }
        let current = service
            .runtime_session_status(&world.key, &world.owner, &get, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current, first);
        let (same, _) = service
            .runtime_session_command(world.key.clone(), change(1), None, None, || true)
            .await
            .unwrap();
        assert_eq!(same, first);
        let changed = Request {
            action: change(2).action,
            ..change(1)
        };
        assert!(
            matches!(service.runtime_session_command(world.key.clone(),changed,None,None,||true).await,Err(e) if e.code=="conflict")
        );
        let writer = &service.canonical_runtime.get().unwrap().durable;
        let last = writer
            .read(move |r| r.session_recovery(expected_last - 1, 2))
            .await
            .unwrap()
            .value;
        assert_eq!(last.len(), 1);
        assert_eq!(last[0].seq, expected_last);
        assert!(
            matches!(&last[0].fact.phase, Phase::Immediate { mutation_id, .. }
            if mutation_id == &update(WINDOW + 1).operation_id)
        );
    }
    service.drain_canonical_runtime().await.unwrap();
}
