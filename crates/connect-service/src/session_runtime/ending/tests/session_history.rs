//! What a participant reads back about one Session: the original revision,
//! source and caller-owned operation name of every fact, before and after the
//! installation is restored from a backup. The Session owner writes these
//! facts, so the Store alone can no longer produce them.
use super::*;
use crate::session_runtime::durable_open::durable_installation_for_backup;
use connect_protocol::events::{
    EventQuery, JournalData, JournalEvent, SnapshotItem, SnapshotQuery,
};

struct Reader<'a> {
    world: &'a TestStore,
    key: String,
}
impl Reader<'_> {
    fn cursor(&self) -> String {
        self.world
            .store
            .conversation_snapshot(
                &self.key,
                &self.world.conversation,
                SnapshotQuery {
                    page: None,
                    limit: Some(100),
                },
            )
            .unwrap()
            .cursor
    }
    /// Every Session fact after `cursor`, with its Session as it was then.
    fn facts(&self, cursor: &str) -> Vec<(JournalEvent, u64, u64)> {
        let page = self
            .world
            .store
            .conversation_events(
                &self.key,
                &self.world.conversation,
                EventQuery {
                    after: Some(cursor.into()),
                    limit: Some(100),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(!page.resync_required && !page.has_more);
        page.events
            .into_iter()
            .filter_map(|event| {
                let session = match &event.data {
                    JournalData::SessionControl(v) => v.clone(),
                    JournalData::SessionEnded(v) => v.session.clone(),
                    _ => return None,
                };
                Some((event, session.revision, session.topology_revision))
            })
            .collect()
    }
}
fn names(facts: &[(JournalEvent, u64, u64)]) -> Vec<Option<&str>> {
    facts
        .iter()
        .map(|(event, ..)| event.operation_id.as_deref())
        .collect()
}
fn facts_stored(world: &TestStore) -> i64 {
    rusqlite::Connection::open(world.store.path())
        .unwrap()
        .query_row("SELECT count(*) FROM durable_journal_facts", [], |r| {
            r.get(0)
        })
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_facts_keep_their_versions_source_and_private_operation_names_across_a_backup() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("history.sqlite"));
    let peer = world
        .store
        .membership_snapshot(&world.key, &world.conversation)
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id != world.owner)
        .unwrap();
    let service = crate::Service::new(world.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let peer_key = world
        .store
        .issue(&peer.identity_id, connect_store::Scope::operator(), expiry)
        .unwrap()
        .id;
    let run = |service: Arc<crate::Service>, key: &str, request: Request| {
        let key = key.to_owned();
        async move {
            service
                .canonical_session_held(key, request, None, None, None)
                .await
        }
    };
    let invite = Request {
        action: Action::Invite {
            participants: vec![peer.participant_id.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
        ..invitation(&world)
    };
    let owner = Reader {
        world: &world,
        key: world.key.clone(),
    };
    let other = Reader {
        world: &world,
        key: peer_key.clone(),
    };
    let (start, other_start) = (owner.cursor(), other.cursor());

    // A refused write leaves no fact, no Session and no used name.
    let raw = rusqlite::Connection::open(world.store.path()).unwrap();
    let before = facts_stored(&world);
    raw.execute_batch(
        "CREATE TRIGGER refuse_session BEFORE INSERT ON durable_journal_facts
         WHEN NEW.session_k IS NOT NULL BEGIN SELECT RAISE(ABORT,'refused'); END;",
    )
    .unwrap();
    assert!(run(service.clone(), &world.key, invite.clone())
        .await
        .is_err());
    raw.execute_batch("DROP TRIGGER refuse_session").unwrap();
    drop(raw);
    assert_eq!(facts_stored(&world), before);
    assert!(owner.facts(&start).is_empty());

    let opened = run(service.clone(), &world.key, invite.clone())
        .await
        .unwrap();
    let step = |operation: &str, revision, action| Request {
        operation_id: operation.into(),
        expected_revision: Some(revision),
        action,
        ..invite.clone()
    };
    run(
        service.clone(),
        &peer_key,
        step(
            "accept",
            0,
            Action::Accept {
                capabilities: json!({"audio":["g.711-mu"]}),
            },
        ),
    )
    .await
    .unwrap();
    run(
        service.clone(),
        &world.key,
        step(
            "role-fact",
            1,
            Action::Role {
                participant_id: peer.participant_id.clone(),
                role: "speaker".into(),
            },
        ),
    )
    .await
    .unwrap();

    // Later changes do not rewrite an earlier fact's own version, and only
    // the caller of a command sees the name that caller gave it.
    let mine = owner.facts(&start);
    let theirs = other.facts(&other_start);
    assert_eq!(names(&mine), [Some("open"), None, Some("role-fact")]);
    assert_eq!(names(&theirs), [None, Some("accept"), None]);
    for facts in [&mine, &theirs] {
        assert_eq!(
            facts.iter().map(|(_, _, t)| *t).collect::<Vec<_>>(),
            [0, 1, 2]
        );
        for (event, revision, _) in facts {
            assert_eq!(event.revision, *revision);
            assert_eq!(event.session_id.as_deref(), Some("solo"));
            assert_eq!(event.source.kind, "connect-session-lifecycle");
            assert_eq!(
                Some(event.source.correlation_id.as_str()),
                event.session_id.as_deref()
            );
        }
        assert!(facts.windows(2).all(|p| p[0].1 < p[1].1));
    }

    let backup = directory.path().join("backup.sqlite");
    world.store.backup(&backup).unwrap();
    let binding = durable_installation_for_backup(world.store.path())
        .unwrap()
        .unwrap();
    let mut file = backup.as_os_str().to_owned();
    file.push(".durable-installation");
    std::fs::copy(binding, std::path::Path::new(&file)).unwrap();

    // The original keeps moving. The copy must not follow it.
    run(
        service.clone(),
        &world.key,
        step(
            "end",
            2,
            Action::End {
                reason_code: 200,
                reason: "cleared".into(),
            },
        ),
    )
    .await
    .unwrap();
    let ended = owner.facts(&start);
    assert_eq!(ended.len(), 4);
    assert_eq!(names(&ended)[3], Some("end"));
    assert_eq!(names(&other.facts(&other_start))[3], None);
    service.drain_canonical_runtime().await.unwrap();
    drop(service);

    let store =
        Arc::new(connect_store::Store::open(&backup, connect_protocol::Limits::default()).unwrap());
    let restored = TestStore {
        session_view: Default::default(),
        offer_directory: Default::default(),
        store,
        owner: world.owner.clone(),
        key: world.key.clone(),
        conversation: world.conversation.clone(),
        conversation_k: world.conversation_k,
    };
    let service = crate::Service::new(restored.store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let stored = facts_stored(&restored);
    let replay = run(service.clone(), &restored.key, invite).await.unwrap();
    assert_eq!(replay, opened);
    assert_eq!(facts_stored(&restored), stored);
    let view = restored
        .store
        .session_view(&restored.key, &restored.conversation, "solo")
        .unwrap();
    assert_eq!(view.topology_revision, 2);
    assert_ne!(view.state, "ended");
    let copy = Reader {
        world: &restored,
        key: restored.key.clone(),
    };
    let original = |facts: &[(JournalEvent, u64, u64)]| {
        facts
            .iter()
            .map(|(e, ..)| (e.event_id.clone(), e.revision, e.data.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(original(&copy.facts(&start)), original(&mine));
    let snapshot = restored
        .store
        .conversation_snapshot(
            &restored.key,
            &restored.conversation,
            SnapshotQuery {
                page: None,
                limit: Some(100),
            },
        )
        .unwrap();
    assert!(snapshot.items.iter().any(
        |item| matches!(item, SnapshotItem::Session(s) if s.id == "solo" && s.topology_revision == 2)
    ));
    service.drain_canonical_runtime().await.unwrap();
}

/// A provider request keeps the Session as its claim selected it. A later end
/// is neither put into that request nor a reason to refuse it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_provider_request_keeps_the_session_state_it_selected() {
    let directory = tempfile::tempdir().unwrap();
    let world = TestStore::create(&directory.path().join("provider.sqlite"));
    let store = &world.store;
    let peer = store
        .membership_snapshot(&world.key, &world.conversation)
        .unwrap()
        .participants
        .into_iter()
        .find(|p| p.identity_id != world.owner)
        .unwrap();
    let service = crate::Service::new(store.clone());
    service.install_canonical_runtime().unwrap();
    service.activate_session_journal().await.unwrap();
    let expiry = chrono::Utc::now().timestamp() + 3600;
    let peer_key = store
        .issue(&peer.identity_id, connect_store::Scope::operator(), expiry)
        .unwrap()
        .id;
    store
        .configure_route(
            &world.key,
            &connect_store::Route {
                id: "route".into(),
                identity_id: peer.identity_id.clone(),
                credential_id: peer_key.clone(),
                conversation_id: world.conversation.clone(),
                connector: "vapi".into(),
                target: "12345678-1234-1234-1234-123456789012".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    let invite = Request {
        action: Action::Invite {
            participants: vec![peer.participant_id.clone()],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: json!({"audio":["g.711-mu"]}),
        },
        ..invitation(&world)
    };
    let run = |key: &str, operation: &str, revision, action| {
        let request = Request {
            operation_id: operation.into(),
            expected_revision: revision,
            action,
            ..invite.clone()
        };
        let (service, key) = (service.clone(), key.to_owned());
        async move {
            service
                .canonical_session_held(key, request, None, None, None)
                .await
                .unwrap()
        }
    };
    run(&world.key, "open", None, invite.action.clone()).await;
    let accept = Action::Accept {
        capabilities: json!({"audio":["g.711-mu"]}),
    };
    run(&peer_key, "accept", Some(0), accept).await;
    let claim = |id: &str| {
        store
            .execute(
                &world.key,
                &connect_protocol::Operation::Send {
                    request_id: id.into(),
                    conversation_id: world.conversation.clone(),
                    message: connect_protocol::messages::MessageDraft::text_all(id),
                },
            )
            .unwrap();
        store.claim_provider_job().unwrap().unwrap()
    };
    let states = |job: &connect_store::ProviderJob| -> Vec<String> {
        let view: connect_protocol::ContextView =
            serde_json::from_str(job.context.as_deref().unwrap()).unwrap();
        view.items
            .iter()
            .filter(|item| item.kind.starts_with("session_"))
            .map(|item| {
                let body: serde_json::Value = serde_json::from_str(&item.body).unwrap();
                body["state"].as_str().unwrap().to_owned()
            })
            .collect()
    };
    let job = claim("before-the-end");
    assert_eq!(states(&job), ["invited", "accepted"]);
    let end = Action::End {
        reason_code: 200,
        reason: "cleared".into(),
    };
    run(&world.key, "end", Some(1), end).await;

    // Admission rebuilds the selection and compares it with the claimed one.
    let role = store.acquire_provider_worker().unwrap();
    let permit = store
        .admit_provider_dispatch(
            &role,
            &job,
            &connect_store::AuthorityWait::new(std::time::Duration::from_secs(1)),
        )
        .unwrap();
    assert!(permit.check().is_ok());
    drop(permit);
    // The end was there to be read: the next claim selects it.
    store
        .finish_provider_job(&job, "completed", Some("chat"), None)
        .unwrap();
    assert_eq!(
        states(&claim("after-the-end")),
        ["invited", "accepted", "ended"]
    );
    service.drain_canonical_runtime().await.unwrap();
}
