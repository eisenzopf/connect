//! Current-authority binding, pair ownership and durable connection cleanup.
use super::MediaState;
use connect_store::{SipConnectionEnd, Store};
use rvoip_core::{adapter::EndReason, ids::ConnectionId, Orchestrator};
use rvoip_vapi::VapiAdapter;
use std::sync::Arc;

pub(super) async fn finish_connection(
    orchestrator: &Arc<Orchestrator>,
    store: &Arc<Store>,
    state: &mut MediaState,
    connection_id: &ConnectionId,
    end: SipConnectionEnd,
) {
    state.released(&super::Target::Binding(connection_id.clone()));
    if let Some(session) = state.sessions.get(connection_id) {
        state.retry_after_release(super::Target::Projection(session.clone()));
    }
    state.visible_bindings.remove(connection_id);
    state.credentials.remove(connection_id);
    let sip_leg = state.sip_legs.remove(connection_id);
    for waiting in state.waiting_by_session.values_mut() {
        waiting.retain(|candidate| candidate != connection_id);
    }
    state
        .waiting_by_session
        .retain(|_, waiting| !waiting.is_empty());
    let paired = state.paired_connections.remove(connection_id);
    if let Some(peer) = paired.as_ref() {
        state.paired_connections.remove(peer);
    }
    for id in std::iter::once(connection_id).chain(paired.as_ref()) {
        if let Some(bridge) = state.video_bridges.remove(id) {
            bridge.shutdown().await;
        }
    }
    state.vapi.end_connection(connection_id).await;
    // Physical absence retires the socket immediately. It cannot acknowledge
    // the Session End, even when the original credential has since expired.
    if let Err(error) = store.unbind_session_connection(connection_id.as_str()) {
        tracing::warn!(code = error.code, "could not retire media socket");
    }
    if state.routed_connections.contains(connection_id) {
        if let Some(sid) = state.sessions.get(connection_id) {
            if let Err(error) = state.route_work.end(store, sid, "media-leg-ended").await {
                // The worker now owns the exact unsettled End until drain.
                tracing::error!(code = error.code, "Routed Session End remains unsettled");
            }
        }
        state.routed_connections.remove(connection_id);
    }
    state.sessions.remove(connection_id);
    if sip_leg.is_some() {
        if let Err(error) = store.observe_sip_connection_end(
            connection_id.as_str(),
            end,
            if end == SipConnectionEnd::Failed {
                "sip-connection-failed"
            } else {
                "sip-connection-ended"
            },
        ) {
            tracing::warn!(code = error.code, "could not persist SIP leg termination");
        }
    }
    if let Some(peer) = paired {
        state
            .end_bound(orchestrator, &peer, EndReason::BridgeTorn)
            .await;
    }
}

pub(super) async fn bind_or_end_routed_connection(
    orchestrator: &Arc<Orchestrator>,
    store: &Arc<Store>,
    vapi: Option<&Arc<VapiAdapter>>,
    state: &mut MediaState,
    connection_id: &ConnectionId,
) {
    let routed = state.routed_connections.contains(connection_id);
    if let Err(reason) =
        bind_and_pair_connection(orchestrator, store, vapi, state, connection_id, routed).await
    {
        tracing::warn!(%connection_id, reason, "media connection could not become ready");
        if routed {
            if let Some(session_id) = state.sessions.get(connection_id) {
                if let Err(error) = state.route_work.end(store, session_id, reason).await {
                    tracing::error!(
                        code = error.code,
                        %session_id,
                        "could not terminate failed routed media session"
                    );
                }
            }
        }
        state
            .end_bound(
                orchestrator,
                connection_id,
                EndReason::Failed {
                    detail: reason.into(),
                },
            )
            .await;
    }
}

pub(super) async fn bind_and_pair_connection(
    orchestrator: &Arc<Orchestrator>,
    store: &Arc<Store>,
    vapi: Option<&Arc<VapiAdapter>>,
    state: &mut MediaState,
    connection_id: &ConnectionId,
    routed: bool,
) -> std::result::Result<(), &'static str> {
    if state
        .cleanup
        .contains(&super::Target::Binding(connection_id.clone()))
    {
        return Err("media-retirement-pending");
    }
    let (Some(credential), Some(durable_session)) = (
        state.credentials.get(connection_id),
        state.sessions.get(connection_id),
    ) else {
        return Ok(());
    };
    let session = store
        .bind_session_connection(credential, durable_session, connection_id.as_str())
        .map_err(|error| {
            tracing::warn!(code = error.code, "could not persist media readiness");
            "media-binding-denied"
        })?;
    let outcome = state
        .vapi
        .bind(
            orchestrator,
            store,
            vapi,
            crate::vapi_media::VapiBinding {
                credential,
                durable_session,
                connection_id,
                routed,
            },
        )
        .await?;
    if outcome == crate::vapi_media::BindOutcome::NoRoute {
        pair_connection(
            orchestrator,
            store,
            state,
            connection_id,
            session.media.iter().any(|kind| kind == "video"),
        )
        .await?;
    }
    Ok(())
}

async fn pair_connection(
    orchestrator: &Arc<Orchestrator>,
    store: &Store,
    state: &mut MediaState,
    connection_id: &ConnectionId,
    video: bool,
) -> std::result::Result<(), &'static str> {
    if state.paired_connections.contains_key(connection_id) {
        return Ok(());
    }
    let Some(session_id) = state.sessions.get(connection_id).cloned() else {
        return Ok(());
    };
    let transport = orchestrator
        .connection_transport(connection_id)
        .map_err(|_| "media-connection-unavailable")?;
    let waiting = state
        .waiting_by_session
        .entry(session_id.clone())
        .or_default();
    let peer_index = waiting.iter().position(|candidate| {
        candidate != connection_id
            && !state
                .cleanup
                .contains(&super::Target::Binding(candidate.clone()))
            && (if video {
                // The durable authority boundary admits only Session participants;
                // require distinct authenticated identities for a video pairing.
                let identities = [candidate, connection_id].map(|id| {
                    orchestrator
                        .connection_principal(id)
                        .ok()
                        .and_then(|principal| match principal.assurance {
                            rvoip_core::IdentityAssurance::TaskScoped { identity, .. }
                            | rvoip_core::IdentityAssurance::UserAuthorized { identity, .. } => {
                                Some(identity)
                            }
                            _ => None,
                        })
                });
                matches!(&identities, [Some(a), Some(b)] if a != b)
            } else {
                orchestrator
                    .connection_transport(candidate)
                    .is_ok_and(|candidate_transport| candidate_transport != transport)
            })
    });
    let Some(peer_index) = peer_index else {
        if !waiting.contains(connection_id) {
            waiting.push(connection_id.clone());
        }
        return Ok(());
    };
    let peer = waiting.remove(peer_index);
    if waiting.is_empty() {
        state.waiting_by_session.remove(&session_id);
    }
    for id in [&peer, connection_id] {
        let credential = state.credentials.get(id).ok_or("media-binding-denied")?;
        let authorized = if credential.starts_with(connect_protocol::tasks::TASK_PRINCIPAL_PREFIX) {
            store.authorize_native_task_session_binding(credential, &session_id)
        } else {
            store.authorize_session_binding(credential, &session_id)
        };
        if authorized.is_err() {
            return Err("media-binding-denied");
        }
    }
    if video
        && transport == rvoip_core::connection::Transport::Quic
        && orchestrator
            .connection_transport(&peer)
            .is_ok_and(|peer| peer == transport)
    {
        // Native AV forwarding remains explicit authorized UCTP fanout. Own
        // only its paired lifecycle so either terminal leg closes its peer.
        state
            .paired_connections
            .insert(peer.clone(), connection_id.clone());
        state.paired_connections.insert(connection_id.clone(), peer);
        return Ok(());
    }
    match orchestrator
        .bridge_connections(peer.clone(), connection_id.clone())
        .await
    {
        Ok(_) => {
            if video {
                match orchestrator
                    .bridge_encoded_video(peer.clone(), connection_id.clone())
                    .await
                {
                    Ok(Some(bridge)) => {
                        state.video_bridges.insert(connection_id.clone(), bridge);
                    }
                    _ => {
                        state
                            .end_bound(orchestrator, &peer, EndReason::BridgeTorn)
                            .await;
                        return Err("video-stream-bridge-failed");
                    }
                }
            }
            state
                .paired_connections
                .insert(peer.clone(), connection_id.clone());
            state.paired_connections.insert(connection_id.clone(), peer);
            Ok(())
        }
        Err(error) => {
            tracing::warn!(%error, "could not bridge cross-transport Session peers");
            state
                .waiting_by_session
                .entry(session_id)
                .or_default()
                .push(peer);
            Err("cross-transport-bridge-failed")
        }
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_busy_end_survives_socket_loss_and_fails_drain_with_the_original_body() {
    use connect_protocol::{session_control::Action, Error, Operation, Outcome};
    use connect_service::Service;
    use connect_store::Scope;

    let dir = tempfile::tempdir().unwrap();
    let store =
        Arc::new(Store::initialize(&dir.path().join("route.sqlite3"), Default::default()).unwrap());
    let human = store.create_identity("human").unwrap().id;
    let bot = store.create_identity("bot").unwrap().id;
    let expires = chrono::Utc::now().timestamp() + 600;
    let admin = store.issue(&human, Scope::operator(), expires).unwrap();
    let caller = store
        .issue(&human, Scope::communications(vec![bot.clone()]), expires)
        .unwrap();
    let assistant = store
        .issue(&bot, Scope::communications(vec![human.clone()]), expires)
        .unwrap();
    let (service, core) = Service::connector_host(
        store.clone(),
        Default::default(),
        Default::default(),
        Default::default(),
    )
    .unwrap();
    service.activate_session_journal().await.unwrap();
    let Outcome::Conversation(room) = service
        .execute(
            caller.id.clone(),
            Operation::Create {
                request_id: "create".into(),
                request: connect_protocol::conversations::CreateRequest::persistent(vec![
                    bot.clone()
                ]),
            },
        )
        .await
        .unwrap()
    else {
        panic!("missing conversation");
    };
    store
        .configure_route(
            &admin.id,
            &connect_store::Route {
                id: "vapi".into(),
                identity_id: bot.clone(),
                credential_id: assistant.id,
                conversation_id: room.id.clone(),
                connector: "vapi".into(),
                target: "12345678-1234-1234-1234-123456789012".into(),
                source: None,
                enabled: true,
                incoming_to: connect_protocol::messages::MessageAudience::all(),
            },
        )
        .unwrap();
    let sid = store
        .admit_routed_inbound_session(&caller.id, &room.id, &bot)
        .unwrap()
        .session
        .id;
    let id = ConnectionId::from_string("physical");
    assert_eq!(
        store
            .bind_session_connection(&caller.id, &sid, id.as_str())
            .unwrap()
            .state,
        "ready"
    );

    // Fail after the original worker has actually returned. There is no
    // cancelled future left to carry this error to shutdown.
    let attempts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = attempts.clone();
    store
        .install_runtime_session_commands(move |issuer, request, _| {
            captured.lock().unwrap().push((issuer, request));
            Err(Error::new("authority-busy", "held for test"))
        })
        .unwrap();
    let mut state = MediaState::default();
    state.sessions.insert(id.clone(), sid.clone());
    state.routed_connections.insert(id.clone());
    finish_connection(&core, &store, &mut state, &id, SipConnectionEnd::Ended).await;
    assert_eq!(
        store
            .authorize_session_binding(&caller.id, &sid)
            .unwrap()
            .state,
        "accepted"
    );
    assert_eq!(
        state.route_work.settle(&store).await.unwrap_err().code,
        "authority-busy"
    );
    assert_eq!(
        state
            .route_work
            .end(&store, &sid, "server-shutdown")
            .await
            .unwrap_err()
            .code,
        "authority-busy"
    );
    assert_eq!(attempts.lock().unwrap().len(), 1);
    assert_eq!(
        store.require_routed_inbound_drain().unwrap_err().code,
        "incomplete-drain"
    );

    // Even a second Store caller must use the identical reason and revision.
    assert_eq!(
        store
            .end_routed_inbound_session(&sid, "different")
            .unwrap_err()
            .code,
        "authority-busy"
    );
    {
        let received = attempts.lock().unwrap();
        assert_eq!(received.len(), 2);
        assert!(received[0] == received[1]);
        let (issuer, original) = &received[0];
        assert_eq!(issuer, &caller.id);
        assert_eq!(original.operation_id, format!("route-end-{sid}"));
        assert!(original.expected_revision.is_some());
        assert!(
            matches!(&original.action, Action::End { reason, .. } if reason == "media-leg-ended")
        );
    }
    // The Store also catches unbound obligations, e.g. an admission rollback.
    let worker = super::MediaLifecycle::start(
        core,
        store.clone(),
        service.readiness.clone(),
        None,
        Default::default(),
    )
    .unwrap();
    assert!(worker
        .shutdown()
        .await
        .unwrap_err()
        .to_string()
        .contains("incomplete-drain"));
    assert_eq!(attempts.lock().unwrap().len(), 2);
    service.drain_canonical_runtime().await.unwrap();
}
