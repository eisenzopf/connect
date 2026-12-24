//! Public decisions at real provider creation/export uncertainty boundaries.
use super::*;
#[allow(clippy::too_many_arguments)]
pub(super) async fn case(
    f: &Fixture,
    clients: &mut [CanonicalClient],
    cid: &str,
    sh: u16,
    th: u16,
    credential: &connect_store::IssuedCredential,
    command: &TransitionCommand,
    bridge: &mut Bridge,
    record: &str,
    provider: &Provider,
    bodies: &mut mpsc::UnboundedReceiver<Value>,
    remote_clock: tokio::time::Instant,
    primary_clock: tokio::time::Instant,
    mode: Case,
    record_uuid: Option<&str>,
) {
    let observed = tokio::time::timeout(Duration::from_secs(6), bodies.recv()).await;
    let create = match observed {
        Ok(Some(body)) => body,
        other => {
            let facts = live::operation(f, &credential.id, &command.operation_id).await;
            panic!("provider create was not observed: {other:?}; bridge={:?}; runtime={:?}; operation={facts:?}",bridge.status(),f.server.service.canonical_runtime_snapshot());
        }
    };
    assert_eq!(create["assistantId"], "private-fixture-assistant");
    assert!(!create
        .to_string()
        .contains("authorized provider history marker"));
    let mut cfg = canonical_http_config(f);
    cfg.credential = credential.token.clone();
    let mut client = CanonicalHttpClient::open(cfg.clone()).await.unwrap();
    let cancel_scope = CommandScope {
        conversation_id: Some(cid.into()),
        session_id: Some(command.session_id.clone()),
        connection_id: command.connection_id.clone(),
        operation_id: Some("cancel-private-provider-initialization".into()),
        ..Default::default()
    };
    let cancel_body = json!({"operation_id":command.operation_id,"reason":"cancel private provider initialization"});
    if matches!(
        mode,
        Case::AutomaticCancelExport
            | Case::AutomaticCancelRecordExport
            | Case::AutomaticCancelCreation
            | Case::AutomaticCancelCreationRecordOutage
    ) {
        if matches!(
            mode,
            Case::AutomaticCancelExport | Case::AutomaticCancelRecordExport
        ) {
            let observed = tokio::time::timeout(Duration::from_secs(6), bodies.recv()).await;
            let export = match observed {
                Ok(Some(body)) => body,
                other => {
                    let facts = live::phases(f, record);
                    panic!("provider export was not observed: {other:?}; bridge={:?}; phases={facts:?}; now={}; runtime={:?}",bridge.status(),chrono::Utc::now().timestamp(),f.server.service.canonical_runtime_snapshot());
                }
            };
            assert_eq!(export["type"], "add-message");
            assert!(export
                .to_string()
                .contains("authorized provider history marker"));
            if let Some(uuid) = record_uuid {
                let content = export["message"]["content"].as_str().unwrap();
                let data = content.split_once("permission. ").unwrap().1;
                let view: connect_protocol::ContextView = serde_json::from_str(data).unwrap();
                let item = view.items.iter().find(|v| v.source_id == uuid).unwrap();
                let reference = item.record.as_ref().unwrap();
                assert_eq!(reference.uuid, uuid);
                assert_eq!(reference.session_id, "supervised-record-source");
                assert_eq!(reference.revision, 1);
                assert_eq!(
                    reference.state,
                    connect_protocol::ContextRecordState::Available
                );
                assert_eq!(
                    reference.content_hash.as_deref(),
                    Some(
                        format!(
                            "sha512-{}",
                            base64::engine::general_purpose::URL_SAFE_NO_PAD
                                .encode(sha2::Sha512::digest(item.body.as_bytes()))
                        )
                        .as_str()
                    )
                );
            }
        }
        // Cancellation records intent while an already submitted authorized
        // export can still acknowledge. It must forbid the next native effect,
        // rather than inventing cancellation of the earlier provider write.
        live::cancel(&mut client, &cancel_body, &cancel_scope).await;
        let pending = live::operation(f, &credential.id, &command.operation_id).await;
        assert!(pending.cancel_requested);
        assert_eq!(
            pending.state,
            connect_protocol::transitions::OperationState::Preparing,
            "the owner of the possible provider still reports its end"
        );
        let phases = live::phases(f, record);
        assert!(!phases.delivered && !phases.closed);
        let deleting = if mode == Case::AutomaticCancelRecordExport {
            // Mutation is independently authorized by the installation operator.
            // The pending export still retains its original record custody.
            let mut admin = canonical_http_config(f);
            admin.credential = f.admin.clone();
            let mut api = connect_client::application::ApplicationClient::open(admin)
                .await
                .unwrap();
            let request = connect_protocol::record_mutations::Request {
                operation_id: "erase-record-during-private-export".into(),
                conversation_id: cid.into(),
                session_id: "supervised-record-source".into(),
                uuid: record_uuid.unwrap().into(),
                expected_revision: 1,
                action: connect_protocol::record_mutations::Action::Delete,
            };
            let deleting = tokio::spawn(async move {
                let receipt = api.mutate_record(request.clone()).await.unwrap();
                assert_eq!(receipt.revision, 2);
                assert_eq!(receipt.uuid, request.uuid);
                let replay = api.mutate_record(request).await.unwrap();
                assert!(
                    receipt == replay,
                    "record mutation replay changed its original receipt"
                );
            });
            // The writer acquires member identities before the Conversation.
            // Probe all current members so ordering cannot hide its reservation
            // on an earlier identity behind the retained export reader.
            let readers = {
                f.server
                    .store
                    .membership_snapshot(&credential.id, cid)
                    .unwrap()
                    .participants
                    .into_iter()
                    .filter(|p| p.active)
                    .map(|p| {
                        connect_store::AuthorityScope::identity(
                            &p.identity_id,
                            connect_store::AuthorityMode::Read,
                        )
                        .unwrap()
                    })
                    .collect::<Vec<_>>()
            };
            let until = tokio::time::Instant::now() + Duration::from_secs(1);
            loop {
                match f.server.store.try_acquire_authority(&readers) {
                    Err(e) if e.code == "authority-busy" => break,
                    Ok(held) => drop(held),
                    Err(e) => panic!("erasure admission probe: {}", e.code),
                }
                assert!(
                    tokio::time::Instant::now() < until,
                    "record erasure writer never queued"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(
                !deleting.is_finished(),
                "erasure completed before exact export acknowledgement"
            );
            Some(deleting)
        } else {
            None
        };
        if mode == Case::AutomaticCancelCreationRecordOutage {
            // The actual HTTP create has returned while recording its captured
            // reference is refused. Other current call IO remains usable.
            clocked_audio_reaches(clients, sh, th, 121100, remote_clock).await;
            clients.swap(0, 1);
            clocked_audio_reaches(clients, th, sh, 122100, primary_clock).await;
            clients.swap(0, 1);
            assert_eq!(provider.creations.load(Ordering::SeqCst), 1);
            assert_eq!(provider.exports.load(Ordering::SeqCst), 0);
            assert!(!live::phases(f, record).created);
            live::accept_observations(f, "hold_private_created_receipt");
        } else {
            if mode != Case::AutomaticCancelRecordExport {
                // The provider still holds the request and its owner still
                // holds its reader. The caller's audio goes on without a gap.
                clocked_audio(clients, sh, th, 121200, remote_clock, 50).await;
                clients.swap(0, 1);
                clocked_audio(clients, th, sh, 122100, primary_clock, 50).await;
                clients.swap(0, 1);
                assert!(!live::phases(f, record).closed);
            }
            provider.release_ack.notify_one();
        }
        if let Some(deleting) = deleting {
            tokio::time::timeout(Duration::from_secs(6), deleting)
                .await
                .unwrap()
                .unwrap();
        }
        live::cancel(&mut client, &cancel_body, &cancel_scope).await;
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(12), bridge.context_ready())
            .await
            .unwrap()
            .is_err()
    );
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    let facts = loop {
        let current = live::operation(f, &credential.id, &command.operation_id).await;
        let facts = (
            current.state,
            current.cancel_requested,
            live::phases(f, record),
        );
        if matches!(bridge.status(), PrivateVapiStatus::Stopped { .. })
            && (mode == Case::AutomaticLostCreationResponse
                || facts.0 == connect_protocol::transitions::OperationState::Cancelled)
        {
            break facts;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "initialization did not settle: {facts:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    if matches!(
        mode,
        Case::AutomaticCancelExport
            | Case::AutomaticCancelRecordExport
            | Case::AutomaticCancelCreation
            | Case::AutomaticCancelCreationRecordOutage
    ) {
        let exported = matches!(
            mode,
            Case::AutomaticCancelExport | Case::AutomaticCancelRecordExport
        );
        assert_eq!(
            facts,
            (
                connect_protocol::transitions::OperationState::Cancelled,
                true,
                live::Phases {
                    started: true,
                    created: true,
                    export_started: exported,
                    delivered: exported,
                    closed: true,
                    ..Default::default()
                }
            )
        );
        assert_eq!(
            provider.exports.load(Ordering::SeqCst),
            usize::from(exported)
        );
        assert_eq!(provider.ended.load(Ordering::SeqCst), 1);
    } else {
        assert_eq!(
            facts,
            (
                connect_protocol::transitions::OperationState::Unknown,
                false,
                live::Phases {
                    started: true,
                    uncertain: true,
                    ..Default::default()
                }
            )
        );
        assert_eq!(provider.exports.load(Ordering::SeqCst), 0);
        assert_eq!(provider.ended.load(Ordering::SeqCst), 0);
        live::cancel(&mut client, &cancel_body, &cancel_scope).await;
        assert_eq!(
            live::operation(f, &credential.id, &command.operation_id)
                .await
                .state,
            connect_protocol::transitions::OperationState::Unknown,
            "a lost creation response cannot prove cancellation"
        );
    }
    for _ in 0..2 {
        let replay = client.transition(command.clone()).await.unwrap();
        assert_eq!(replay.operation_id.as_str(), command.operation_id);
        assert_eq!(
            serde_json::to_value(replay.state).unwrap(),
            json!(if mode != Case::AutomaticLostCreationResponse {
                "cancelled"
            } else {
                "unknown"
            })
        );
    }
    assert_eq!(provider.creations.load(Ordering::SeqCst), 1);
    assert_eq!(provider.private_audio.load(Ordering::SeqCst), 0);
    assert_eq!(live::contexts(f, record), 1);
    clocked_audio_reaches(clients, sh, th, 123100, remote_clock).await;
    clients.swap(0, 1);
    clocked_audio_reaches(clients, th, sh, 124100, primary_clock).await;
    clients.swap(0, 1);
}
