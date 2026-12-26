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
    decision_race(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_additional_invitation_cannot_steal_the_accept_or_cancel_revision() {
    decision_race(true).await;
}

async fn decision_race(include_third: bool) {
    let (mut f, owner, room, mut guest, target) = setup().await;
    let third = if include_third {
        let id = create_identity(&f, "race-third").await;
        let revision = room.refresh(options()).await.unwrap().revision;
        let added = room
            .add_participant(
                id.parse().unwrap(),
                sdk::IdentityKind::External,
                "participant".into(),
                revision,
                mutation("race-member"),
            )
            .await
            .unwrap()
            .wait(options())
            .await
            .unwrap()
            .value;
        Some(added.id().clone())
    } else {
        None
    };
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
    // A concurrent extension cannot apply before acceptance, nor can it
    // reuse revision zero if acceptance or cancellation wins first.
    let mut manager = http(&f, &f.client.credential).await;
    let ready = tokio::sync::Barrier::new(if include_third { 3 } else { 2 });
    let (accepted, cancelled, additional) = tokio::join!(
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
        },
        async {
            let target = third?;
            let mut invitation = solo(cid, "racing", "race-extend", Some(0));
            let Action::Invite { participants, .. } = &mut invitation.action else {
                unreachable!()
            };
            participants.push(target.as_str().into());
            ready.wait().await;
            Some(manager.session_command(invitation).await)
        }
    );
    drop(manager);
    if let Some(result) = additional {
        let Err(ClientError::Application(problem)) = result else {
            panic!("a competing extension must receive an explicit refusal")
        };
        assert_eq!(problem.code, "conflict");
    }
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
    if include_third {
        require_hidden(&f, &f.client.credential, cid, "race-extend").await;
    }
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
    let successor = identities::party_with_scope(
        &f,
        &f.client.identity_id,
        211,
        vec!["audio".into()],
        Scope::collaboration(vec!["*".into()]),
    );
    assert_ne!(successor.credential, f.client.credential);
    let fresh = sdk::Client::connect(successor, "tnt_default".parse().unwrap())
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
    let peer = sdk::Client::connect(guest.clone(), "tnt_default".parse().unwrap())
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
    // connect-uctp.md: read_at is diagnostic. Only a different resource
    // changes the read operation, even when the same recipient owns both.
    let changed = chrono::Utc::now() - chrono::Duration::seconds(10);
    let diagnostic = view
        .report_read(id.clone(), changed.to_rfc3339(), mutation("read-public"))
        .await
        .unwrap()
        .wait(options())
        .await
        .unwrap();
    assert_eq!(diagnostic.snapshot.record_id, first.snapshot.record_id);
    assert!(diagnostic.value == first.value);
    room.send(
        "public-next".parse().unwrap(),
        one(target.clone()),
        "next message".into(),
        mutation("send-next"),
    )
    .await
    .unwrap()
    .wait(options())
    .await
    .unwrap();
    let next: sdk::MessageId = "public-next".parse().unwrap();
    let Err(problem) = view
        .report_read(next.clone(), changed.to_rfc3339(), mutation("read-public"))
        .await
    else {
        panic!("a different message reused the signed read receipt")
    };
    assert_eq!(problem.kind, sdk::ErrorKind::Conflict);
    assert_eq!(problem.certainty, sdk::Certainty::Refused);
    let mut http_peer = http(&f, &guest.credential).await;
    let original = http_peer
        .report_read("read-public", room.id().as_str(), id.as_str(), changed)
        .await
        .unwrap();
    assert_eq!(original.message_id.as_str(), id.as_str());
    assert!(matches!(
        http_peer.report_read("read-public", room.id().as_str(), next.as_str(), changed).await,
        Err(ClientError::Application(problem)) if problem.code == "conflict"
    ));
    let restored = peer
        .restore(saved, peer.operation_kinds().message_read)
        .unwrap();
    assert_eq!(
        restored.status(options()).await.unwrap().record_id,
        first.snapshot.record_id
    );
    let bounded = view.history(query(), options()).await.unwrap();
    assert_eq!(bounded.messages.len(), 1);
    let mut continuation = query();
    continuation.cursor = Some(bounded.next_cursor.expect("one position remains"));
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
    assert!(matches!(view.history(continuation, options()).await,
        Err(e) if e.kind == sdk::ErrorKind::Authentication));
    assert!(matches!(restored.status(options()).await,
        Err(e) if e.kind == sdk::ErrorKind::Authentication));
    peer.close(options()).await.unwrap();
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}

/// A refusal of a revoked bearer on the HTTP dispatcher. It names no
/// original outcome and is never an accepted reply.
fn revoked_http<T>(reply: connect_client::Result<T>, call: &str) -> String {
    match reply {
        Ok(_) => panic!("{call}: revoked credential received an HTTP result"),
        Err(ClientError::Authentication) => "authentication".into(),
        Err(ClientError::Application(problem)) => {
            assert!(
                ["unauthorized", "forbidden"].contains(&problem.code.as_str()),
                "{call}: unexpected refusal {}",
                problem.code
            );
            problem.code
        }
        Err(error) => panic!("{call}: revoked credential got {error:?}"),
    }
}

/// A refusal of a revoked credential on the signed dispatcher, whether the
/// SDK refuses the call or its first wait.
async fn revoked_signed<T>(
    reply: std::result::Result<sdk::Operation<T>, sdk::Error>,
    call: &str,
) -> sdk::Error {
    let error = match reply {
        Err(error) => error,
        Ok(pending) => match pending.wait(options()).await {
            Err(error) => error,
            Ok(_) => panic!("{call}: revoked credential replayed the original outcome"),
        },
    };
    assert_eq!(error.kind, sdk::ErrorKind::Authentication, "{call}");
    assert_eq!(error.certainty, sdk::Certainty::Refused, "{call}");
    error
}

/// Observe the terminal notice through the client's local invitation
/// inbox. These clients have no incoming calls. One read after the notice
/// must fail locally without a new reply from the server.
async fn retired(client: &sdk::Client, view: &sdk::Conversation, call: &str) {
    let mut inbox = client.incoming_invitations(options());
    let Err(end) = inbox.next().await else {
        panic!("{call} expected a retired inbox");
    };
    assert_eq!(end.kind, sdk::ErrorKind::Authentication, "{call}");
    assert_eq!(end.certainty, sdk::Certainty::Refused, "{call}");
    assert!(end.problem.is_none());
    let query = sdk::MessageHistoryQuery {
        limit: Some(1),
        ..Default::default()
    };
    let Err(error) = view.history(query, options()).await else {
        panic!("{call} revoked credential read history");
    };
    assert_eq!(error.kind, sdk::ErrorKind::Authentication, "{call}");
    assert_eq!(error.certainty, sdk::Certainty::Refused, "{call}");
    assert!(error.problem.is_none(), "{call} must fail locally");
}

async fn revoke(f: &Fixture, credential: &str) {
    let store = f.server.store.clone();
    let admin = store.authenticate(&f.admin).unwrap();
    let id = store.authenticate(credential).unwrap().credential_id;
    tokio::time::timeout(
        Duration::from_secs(3),
        tokio::task::spawn_blocking(move || store.revoke(&admin, &id)),
    )
    .await
    .expect("revocation is bounded")
    .unwrap()
    .unwrap();
    assert!(f.server.store.authenticate(credential).is_err());
}

/// RTEST-976 (ALIGN-013). RTEST-511 narrows scope and withdraws
/// membership but never revokes the credential itself. Here both credentials
/// that issued the three revision 6 originals (conversation.close,
/// message.history, message.read) are revoked. Neither dispatcher replays an
/// original, serves history or restores a status to them. Current authority
/// still reads the same records and no replay adds a journal fact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoked_credentials_cannot_replay_revision_6_originals_on_either_route() {
    let (f, owner, room, guest, target) = setup().await;
    let cid = room.id().as_str().to_owned();
    let closer = identities::party_with_scope(
        &f,
        &f.client.identity_id,
        209,
        vec!["audio".into()],
        Scope::collaboration(vec!["*".into()]),
    );
    let peer = sdk::Client::connect(guest.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let closing = sdk::Client::connect(closer.clone(), "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let view = peer.conversation_by_id(room.id().clone());
    let id: sdk::MessageId = "revoked-message".parse().unwrap();
    room.send(
        id.clone(),
        one(target.clone()),
        "revocation target".into(),
        mutation("send-revoked"),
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
    // Allowed: each original commits once under the current credential.
    assert_eq!(
        view.history(query(), options()).await.unwrap().messages[0].message_id,
        id
    );
    let at = chrono::Utc::now();
    let read = view
        .report_read(id.clone(), at.to_rfc3339(), mutation("revoked-read"))
        .await
        .unwrap();
    let read_saved = read.reference_json();
    let read_record = read.wait(options()).await.unwrap().snapshot.record_id;
    let mut bearer = http(&f, &guest.credential).await;
    assert_eq!(
        bearer
            .history(&cid, serde_json::from_value(json!({"limit":1})).unwrap())
            .await
            .unwrap()
            .messages
            .len(),
        1
    );
    let original = bearer
        .report_read("revoked-read-http", &cid, id.as_str(), at)
        .await
        .unwrap();
    let replay = bearer
        .report_read("revoked-read-http", &cid, id.as_str(), at)
        .await
        .unwrap();
    assert_eq!(replay, original);
    let later = bearer
        .report_read(
            "revoked-read-http",
            &cid,
            id.as_str(),
            at - chrono::Duration::seconds(1),
        )
        .await
        .unwrap();
    assert_eq!(later, original);
    let close = closing
        .conversation_by_id(room.id().clone())
        .close(
            sdk::ConversationCloseOptions {
                reason: Some("revocation".into()),
                reason_code: Some(200),
                expected_revision: None,
            },
            mutation("revoked-close"),
        )
        .await
        .unwrap();
    let close_saved = close.reference_json();
    let close_record = close.wait(options()).await.unwrap().snapshot.record_id;
    let cursor = position(&f, &f.client.credential, &cid).await;
    revoke(&f, &guest.credential).await;
    revoke(&f, &closer.credential).await;

    // Signed route, on the clients that issued the originals.
    // Either the authenticated denial arrives first (a keyless read),
    // or the signed retirement notice has already closed the client.
    let Err(error) = view.history(query(), options()).await else {
        panic!("revoked credential read history before retirement");
    };
    let status = error.problem.as_ref().map(|problem| problem.code);
    assert_eq!(error.kind, sdk::ErrorKind::Authentication, "{error:?}");
    assert!(error.observation.is_none() && error.operation.is_none());
    assert!(
        matches!(
            (status, error.certainty),
            (Some(401 | 403), sdk::Certainty::ReadOnly) | (None, sdk::Certainty::Refused)
        ),
        "unexpected history denial {status:?} {:?}",
        error.certainty
    );
    // A replay sent before the notice would rightly be uncertain. These are
    // known to be unsent, so each must be refused.
    retired(&peer, &view, "message.history").await;
    retired(
        &closing,
        &closing.conversation_by_id(room.id().clone()),
        "closer history",
    )
    .await;
    let replayed = view
        .report_read(id.clone(), at.to_rfc3339(), mutation("revoked-read"))
        .await;
    let refused = revoked_signed(replayed, "message.read replay").await;
    assert!(
        refused.observation.is_none(),
        "refusal disclosed the original"
    );
    let replayed = closing
        .conversation_by_id(room.id().clone())
        .close(
            sdk::ConversationCloseOptions {
                reason: Some("revocation".into()),
                reason_code: Some(200),
                expected_revision: None,
            },
            mutation("revoked-close"),
        )
        .await;
    let refused = revoked_signed(replayed, "conversation.close replay").await;
    assert!(
        refused.observation.is_none(),
        "refusal disclosed the original"
    );
    let restored = peer
        .restore(read_saved.clone(), peer.operation_kinds().message_read)
        .unwrap();
    assert!(
        matches!(restored.status(options()).await,
        Err(e) if e.kind == sdk::ErrorKind::Authentication),
        "message.read restore"
    );
    let restored = closing
        .restore(
            close_saved.clone(),
            closing.operation_kinds().conversation_close,
        )
        .unwrap();
    assert!(
        matches!(restored.status(options()).await,
        Err(e) if e.kind == sdk::ErrorKind::Authentication),
        "conversation.close restore"
    );
    // A fresh signed connection cannot borrow the revoked credential.
    if let Ok(fresh) = sdk::Client::connect(guest.clone(), "tnt_default".parse().unwrap()).await {
        let fresh_view = fresh.conversation_by_id(room.id().clone());
        assert!(matches!(fresh_view.history(query(), options()).await,
            Err(e) if e.kind == sdk::ErrorKind::Authentication));
        let _ = fresh.close(options()).await;
    }

    // HTTP route with each revoked bearer.
    let mut codes = vec![revoked_http(
        bearer
            .history(&cid, serde_json::from_value(json!({"limit":1})).unwrap())
            .await,
        "HTTP message.history",
    )];
    for original in ["revoked-read", "revoked-read-http"] {
        codes.push(revoked_http(
            bearer.report_read(original, &cid, id.as_str(), at).await,
            "HTTP message.read replay",
        ));
        codes.push(revoked_http(
            bearer
                .operation_get(
                    original,
                    CommandScope {
                        conversation_id: Some(cid.clone()),
                        ..Default::default()
                    },
                )
                .await,
            "HTTP operation.get",
        ));
    }
    let mut closer_bearer = http(&f, &closer.credential).await;
    codes.push(revoked_http(
        closer_bearer
            .close_conversation(
                "revoked-close",
                &cid,
                connect_protocol::conversations::CloseOptions {
                    reason_code: Some(200),
                    reason: Some("revocation".into()),
                    expected_revision: None,
                },
            )
            .await,
        "HTTP conversation.close replay",
    ));
    eprintln!("revoked HTTP refusals {codes:?}");

    // Current authority: the same records and no new fact.
    assert!(resume(&f, &f.client.credential, &cid, &cursor)
        .await
        .is_empty());
    let current = identities::party_with_scope(
        &f,
        &f.client.identity_id,
        210,
        vec!["audio".into()],
        Scope::collaboration(vec!["*".into()]),
    );
    let authority = sdk::Client::connect(current, "tnt_default".parse().unwrap())
        .await
        .unwrap();
    let close_status = authority
        .restore(close_saved, authority.operation_kinds().conversation_close)
        .unwrap()
        .status(options())
        .await
        .unwrap();
    assert_eq!(close_status.record_id, close_record);
    assert!(read_record.is_some());
    authority.close(options()).await.unwrap();
    let _ = peer.close(options()).await;
    let _ = closing.close(options()).await;
    owner.close(options()).await.unwrap();
    f.server.shutdown().await.unwrap();
}
