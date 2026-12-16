//! Public contracts for original IDs across the signed and HTTP dispatchers.
//! The configured listener owns the only membership writer for these calls.
use super::*;

fn audio() -> Value {
    json!({"audio":["g.711-mu"]})
}

// The public operation route deliberately hides missing and out-of-scope
// originals with the same refusal. A lost HTTP reply proves neither.
async fn require_hidden(f: &Fixture, credential: &str, cid: &str, id: &str) {
    let reply = http(f, credential)
        .await
        .operation_get(
            id,
            CommandScope {
                conversation_id: Some(cid.into()),
                ..Default::default()
            },
        )
        .await;
    let Err(ClientError::Application(problem)) = reply else {
        panic!("expected an explicit refusal for the undisclosed operation")
    };
    assert_eq!(problem.code, "forbidden");
}

/// Neither dispatcher may reveal the original outcome to a revoked or
/// insufficiently authorized caller. Neither refusal creates a decision.
async fn refuse_settled(
    f: &Fixture,
    config: &CanonicalClientConfig,
    terminal: &sdk::Operation<sdk::Session>,
    cid: &str,
    allowed: bool,
) {
    let mut bearer = http(f, &config.credential).await;
    for (kind, id, payload) in [
        (
            "operation.cancel",
            "settled-cancel",
            json!({"operation_id":"settled-accept"}),
        ),
        (
            "operation.reconcile",
            "settled-reconcile",
            json!({
                "operation_id":"settled-accept", "outcome":"completed", "evidence_id":"observed"
            }),
        ),
    ] {
        let signed = if kind == "operation.cancel" {
            terminal.cancel(mutation(id)).await
        } else {
            terminal
                .reconcile(
                    sdk::ReconcileOutcome::Completed,
                    "observed".into(),
                    mutation(id),
                )
                .await
        };
        let Err(error) = signed else {
            panic!("settled decision created a mutation")
        };
        assert_eq!(error.certainty, sdk::Certainty::Refused);
        assert_eq!(
            error.kind,
            if allowed {
                sdk::ErrorKind::Conflict
            } else {
                sdk::ErrorKind::Authentication
            }
        );
        assert_eq!(error.operation.unwrap().operation_id.as_str(), id);
        let scope = CommandScope {
            conversation_id: Some(cid.into()),
            session_id: Some("settled".into()),
            operation_id: Some(id.into()),
            ..Default::default()
        };
        let refusal = match bearer.request_value(kind, payload, scope).await {
            Ok(batch) => batch.ack().err().expect("HTTP decision must be refused"),
            Err(error) => error,
        };
        let ClientError::Application(problem) = refusal else {
            panic!("missing typed refusal")
        };
        assert_eq!(problem.code, if allowed { "conflict" } else { "forbidden" });
        require_hidden(f, &config.credential, cid, id).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settled_session_decisions_disclose_conflict_only_after_current_authority_on_both_routes() {
    let (f, owner, room, guest, target) = setup().await;
    let cid = room.id().as_str();
    let peer = sdk::Client::connect(guest.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let session = room
        .invite(
            "settled".parse().unwrap(),
            vec![target.clone()],
            sdk::SessionMedium::Voice,
            "conference".into(),
            audio(),
            mutation("settled-invite"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let accepting = peer
        .conversation_by_id(room.id().clone())
        .session_by_id(session.id().clone());
    let accepted = accepting
        .accept(
            audio(),
            sdk::TopologyRevision::try_from(0).unwrap(),
            mutation("settled-accept"),
        )
        .await
        .unwrap();
    let original = accepted
        .wait(options())
        .await
        .unwrap()
        .snapshot
        .record_id
        .unwrap();
    refuse_settled(&f, &guest, &accepted, cid, true).await;
    assert_eq!(
        accepted.status(options()).await.unwrap().record_id.as_ref(),
        Some(&original)
    );
    let limited = identities::party_with_scope(
        &f,
        &guest.identity_id,
        208,
        vec!["audio".into()],
        Scope::collaboration(vec!["*".into()]),
    );
    let subscriber = sdk::Client::connect(limited.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let restricted = subscriber
        .restore(
            accepted.reference_json(),
            subscriber.operation_kinds().session_accept,
        )
        .unwrap();
    refuse_settled(&f, &limited, &restricted, cid, false).await;
    subscriber.close(options()).await.unwrap();
    let revision = room.refresh(options()).await.unwrap().revision;
    room.participant_by_id(target)
        .remove(revision, mutation("withdraw-accepting-appearance"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    refuse_settled(&f, &guest, &accepted, cid, false).await;
    peer.close(options()).await.unwrap();
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_accept_or_cancel_survives_a_restart_before_the_next_observation() {
    let (mut f, owner, room, mut guest, target) = setup().await;
    let cid = room.id().as_str();
    let call = room
        .invite(
            "racing".parse().unwrap(),
            vec![target],
            sdk::SessionMedium::Voice,
            "conference".into(),
            audio(),
            mutation("race-open"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let at = position(&f, &f.client.credential, cid).await;
    let accept = Request {
        operation_id: "race-accept".into(),
        conversation_id: cid.into(),
        session_id: "racing".into(),
        expected_revision: Some(0),
        by_participant: None,
        action: Action::Accept {
            capabilities: audio(),
        },
    };
    let mut bearer = http(&f, &guest.credential).await;
    // Both issuers must reach the same starting line before either request is sent.
    // The server may serialize them in either order.
    let ready = tokio::sync::Barrier::new(2);
    let (accepted, cancelled) = tokio::join!(
        async {
            ready.wait().await;
            bearer.session_command(accept.clone()).await
        },
        async {
            ready.wait().await;
            call.cancel_invitation(
                487,
                "withdrawn".into(),
                sdk::TopologyRevision::try_from(0).unwrap(),
                mutation("race-cancel"),
            )
            .await
        }
    );
    assert_ne!(
        accepted.is_ok(),
        cancelled.is_ok(),
        "exactly one decision must commit"
    );
    let accepted_won = accepted.is_ok();
    if let Err(error) = cancelled {
        assert_eq!(error.certainty, sdk::Certainty::Refused);
        assert_eq!(
            error.kind,
            sdk::ErrorKind::Conflict,
            "losing cancel problem: {:?}",
            error.problem.as_ref().map(|p| (&p.category, &p.reason))
        );
        assert_eq!(
            error.operation.unwrap().operation_id.as_str(),
            "race-cancel"
        );
    }
    if let Err(error) = accepted {
        let ClientError::Application(problem) = error else {
            panic!("the losing accept must receive an application refusal")
        };
        assert_eq!(problem.code, "conflict");
    }
    let (winner, loser, winner_is_guest) = if accepted_won {
        ("race-accept", "race-cancel", true)
    } else {
        ("race-cancel", "race-accept", false)
    };
    drop(bearer);
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    f.client.endpoint = f.server.address;
    guest.endpoint = f.server.address;
    let (issuer, other) = if winner_is_guest {
        (&guest, &f.client)
    } else {
        (&f.client, &guest)
    };
    let saved = operation_record(&f, &issuer.credential, cid, winner)
        .await
        .unwrap();
    assert_eq!(saved["state"], "completed");
    // A successful authorized read distinguishes a usable credential and
    // listener from an authentication or transport failure after restart.
    let _ = position(&f, &other.credential, cid).await;
    require_hidden(&f, &other.credential, cid, loser).await;
    let fresh = sdk::Client::connect(issuer.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let observed = fresh
        .conversation_by_id(room.id().clone())
        .session_by_id(call.id().clone());
    let zero = sdk::TopologyRevision::try_from(0).unwrap();
    let status = if accepted_won {
        observed
            .accept(audio(), zero, mutation(winner))
            .await
            .unwrap()
            .status(options())
            .await
            .unwrap()
    } else {
        observed
            .cancel_invitation(487, "withdrawn".into(), zero, mutation(winner))
            .await
            .unwrap()
            .status(options())
            .await
            .unwrap()
    };
    assert_eq!(saved["record_id"], status.record_id.unwrap().as_str());
    assert!(resume(&f, &f.client.credential, cid, &at)
        .await
        .iter()
        .all(|e| !matches!(e.data, JournalData::SessionStarted(_))));
    fresh.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

fn one<T>(first: T) -> sdk::NonEmpty<T> {
    sdk::NonEmpty {
        first,
        rest: vec![],
    }
}

async fn setup() -> (
    Fixture,
    sdk::Client,
    sdk::Conversation,
    CanonicalClientConfig,
    sdk::ParticipantId,
) {
    let f = Fixture::with_extra_scopes(
        "EdDSA",
        16,
        true,
        false,
        false,
        &["operation.cancel", "operation.reconcile"],
    )
    .await;
    identities::ready_endpoint_with_capabilities(&f, vec!["audio".into()]).await;
    let mut rights = Scope::collaboration(vec!["*".into()]);
    rights.operations.extend([
        "message_receipt".into(),
        "operation.cancel".into(),
        "operation.reconcile".into(),
    ]);
    let guest =
        identities::party_with_scope(&f, &f.peer.identity_id, 207, vec!["audio".into()], rights);
    let owner = sdk::Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let room = owner
        .create_conversation(
            vec![f.peer.identity_id.parse().unwrap()],
            sdk::ConversationPolicy::Persistent,
            mutation("public-room"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap()
        .value;
    let target = room
        .refresh(options())
        .await
        .unwrap()
        .participants
        .into_iter()
        .find(|m| m.identity_id.as_str() == guest.identity_id)
        .unwrap()
        .id;
    (f, owner, room, guest, target)
}

fn solo(cid: &str, sid: &str, operation: &str, expected_revision: Option<u64>) -> Request {
    Request {
        operation_id: operation.into(),
        conversation_id: cid.into(),
        session_id: sid.into(),
        by_participant: None,
        expected_revision,
        action: Action::Invite {
            participants: vec![],
            medium: "voice".into(),
            intent: "conference".into(),
            capabilities: audio(),
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn solo_is_one_present_issuer_until_addressed_join_and_close_replays_after_restart() {
    let (mut f, owner, room, guest, target) = setup().await;
    let cid = room.id().as_str();
    let mut bearer = http(&f, &f.client.credential).await;
    let waiting = position(&f, &guest.credential, cid).await;
    let opening = room
        .invite(
            "solo-signed".parse().unwrap(),
            vec![],
            sdk::SessionMedium::Voice,
            "conference".into(),
            audio(),
            mutation("open-signed"),
        )
        .await
        .unwrap();
    let first = opening.wait(options()).await.unwrap();
    let session = first.value;
    let assertion = session.receipt_snapshot().unwrap();
    assert_eq!(
        (assertion.state.as_str(), assertion.topology_revision.get()),
        ("accepted", 0)
    );
    let other = solo(cid, "solo-http", "open-http", None);
    let original = bearer.session_command(other.clone()).await.unwrap();
    let connect_protocol::Outcome::SessionControl(control) = &original else {
        panic!("expected a solo receipt")
    };
    assert_eq!(
        (
            control.session.state.as_str(),
            control.session.topology_revision
        ),
        ("accepted", 0)
    );
    for sid in ["solo-signed", "solo-http"] {
        let page = snapshot(&f, &f.client.credential, cid).await;
        let members = page
            .items
            .iter()
            .filter(|entry| {
                entry["kind"] == "session_participant" && entry["data"]["session_id"] == sid
            })
            .collect::<Vec<_>>();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0]["data"]["state"], "present");
        let empty = solo(cid, sid, &format!("empty-{sid}"), Some(0));
        assert!(matches!(
            bearer.session_command(empty).await,
            Err(ClientError::Application(_))
        ));
    }
    assert!(!resume(&f, &guest.credential, cid, &waiting)
        .await
        .iter()
        .any(|e| {
            matches!(
                e.data,
                JournalData::SessionStarted(_) | JournalData::SessionParticipantJoined(_)
            )
        }));
    session
        .invite_participants(
            one(target),
            sdk::SessionMedium::Voice,
            "conference".into(),
            audio(),
            assertion.topology_revision,
            mutation("extend-solo"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    let mut receiver = http(&f, &guest.credential).await;
    receiver
        .session_command(Request {
            conversation_id: cid.into(),
            session_id: "solo-signed".into(),
            operation_id: "join-solo".into(),
            expected_revision: Some(1),
            by_participant: None,
            action: Action::Accept {
                capabilities: audio(),
            },
        })
        .await
        .unwrap();
    assert_eq!(session.refresh(options()).await.unwrap().state, "accepted");
    let replay = room
        .invite(
            session.id().clone(),
            vec![],
            sdk::SessionMedium::Voice,
            "conference".into(),
            audio(),
            mutation("open-signed"),
        )
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(replay.snapshot.record_id, first.snapshot.record_id);
    assert_eq!(
        replay
            .value
            .receipt_snapshot()
            .unwrap()
            .topology_revision
            .get(),
        0
    );
    assert_eq!(bearer.session_command(other).await.unwrap(), original);
    let cursor = position(&f, &f.client.credential, cid).await;
    let closing = room
        .close(
            sdk::ConversationCloseOptions {
                reason: Some("joined".into()),
                reason_code: Some(200),
                expected_revision: None,
            },
            mutation("close-both"),
        )
        .await
        .unwrap();
    let saved = closing.reference_json();
    let completed = closing.wait(options()).await.unwrap();
    let record = completed.snapshot.record_id.unwrap();
    let events = resume(&f, &f.client.credential, cid, &cursor).await;
    let ends = events
        .iter()
        .filter(|e| matches!(e.data, JournalData::SessionEnded(_)))
        .count();
    assert_eq!(ends, 2);
    assert!(matches!(
        events.last().map(|e| &e.data),
        Some(JournalData::ConversationClosed(_))
    ));
    drop((bearer, receiver));
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
    f.server = RunningCanonicalServer::start(f.config.clone())
        .await
        .unwrap();
    f.client.endpoint = f.server.address;
    let fresh = sdk::Client::connect(f.client.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let restored = fresh
        .restore(saved, fresh.operation_kinds().conversation_close)
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(restored.snapshot.record_id.as_ref(), Some(&record));
    assert_eq!(restored.value.id().as_str(), cid);
    let http_status = operation_record(&f, &f.client.credential, cid, "close-both")
        .await
        .unwrap();
    assert_eq!(http_status["record_id"], record.as_str());
    assert_eq!(http_status["result"]["data"]["closed"], true);
    fresh.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_and_explicit_read_share_no_mutation_and_revoke_the_earlier_appearance() {
    let (f, owner, room, guest, target) = setup().await;
    let peer = sdk::Client::connect(guest, "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let view = peer.conversation_by_id(room.id().clone());
    let id: sdk::MessageId = "public-message".parse().unwrap();
    room.send(
        id.clone(),
        one(target.clone()),
        "one message".into(),
        mutation("send-public"),
    )
    .await
    .unwrap()
    .wait(options())
    .await
    .unwrap();
    let query = || sdk::MessageHistoryQuery {
        limit: Some(1),
        ..Default::default()
    };
    let history = view.history(query(), options()).await.unwrap();
    assert_eq!(history.messages.len(), 1);
    assert_eq!(history.messages[0].message_id, id);
    let at = chrono::Utc::now().to_rfc3339();
    let read = view
        .report_read(id.clone(), at.clone(), mutation("read-public"))
        .await
        .unwrap();
    let saved = read.reference_json();
    let first = read.wait(options()).await.unwrap();
    let duplicate = view
        .report_read(id.clone(), at, mutation("read-public"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(first.snapshot.record_id, duplicate.snapshot.record_id);
    assert!(first.value == duplicate.value);
    assert_eq!(first.value.message_id, id);
    assert_eq!(first.value.participant_id, target);
    let restored = peer
        .restore(saved, peer.operation_kinds().message_read)
        .unwrap();
    assert_eq!(
        restored.status(options()).await.unwrap().record_id,
        first.snapshot.record_id
    );
    let revision = room.refresh(options()).await.unwrap().revision;
    room.participant_by_id(target)
        .remove(revision, mutation("remove-reader"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert!(matches!(view.history(query(), options()).await,
        Err(e) if e.kind == sdk::ErrorKind::Authentication));
    assert!(matches!(restored.status(options()).await,
        Err(e) if e.kind == sdk::ErrorKind::Authentication));
    peer.close(options()).await.unwrap();
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
