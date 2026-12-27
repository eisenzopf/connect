//! Explicit policy boundary for unauthenticated SIP and WebRTC callers.
use connect_protocol::{Error, Result};
use connect_service::Service;
use connect_store::{RoutedInboundSession, Store};
use rvoip_core::{
    adapter::RejectReason,
    commands::InboundAction,
    connection::Transport,
    ids::{ConnectionId, ConversationId, ParticipantId, SessionId, TenantId},
    session::SessionMedium,
    Orchestrator,
};
use std::sync::Arc;
use tokio::task::JoinHandle;

#[derive(Clone, Default)]
pub(crate) struct InboundMediaRoutes {
    pub sip: Option<crate::config::InboundMediaRoute>,
    pub webrtc: Option<crate::config::InboundMediaRoute>,
}

pub(crate) struct InboundBinding {
    pub credential_id: String,
    pub session_id: String,
    pub owns_session: bool,
}

// The lifecycle worker handles one event at a time. Keep its exact blocking
// job outside the cancellable event future. If shutdown wins during admission
// or wire acceptance, retire the new route without replaying either command.
#[derive(Default)]
pub(crate) struct RoutedWork {
    active: RouteJob,
    // A failed worker can return before the physical leg disappears. Keep
    // custody per Session so one refusal cannot block unrelated retirements.
    failed: std::collections::HashMap<String, FailedEnd>,
}

struct FailedEnd {
    reason: &'static str,
    error: Error,
}

#[derive(Default)]
enum RouteJob {
    #[default]
    Idle,
    Admitting(JoinHandle<Result<RoutedInboundSession>>),
    Accepted(String),
    Ending {
        sid: String,
        reason: &'static str,
        job: JoinHandle<Result<()>>,
    },
}

impl RoutedWork {
    async fn begin(
        &mut self,
        store: &Arc<Store>,
        route: &crate::config::InboundMediaRoute,
    ) -> Result<RoutedInboundSession> {
        if !matches!(self.active, RouteJob::Idle) {
            return Err(Error::storage());
        }
        // Bound failures by the installed connection budget, including
        // attempts that fail before a socket could be attached.
        if self.failed.len() >= store.limits().connections {
            self.require_settlement(store)?;
        }
        let store = store.clone();
        let route = route.clone();
        self.active = RouteJob::Admitting(Service::spawn_session_worker(move || {
            store.admit_routed_inbound_session(
                &route.credential_id,
                &route.conversation_id,
                &route.assistant_identity_id,
            )
        }));
        let RouteJob::Admitting(job) = &mut self.active else {
            unreachable!()
        };
        let result = job.await;
        self.active = RouteJob::Idle;
        let admitted = result.map_err(|_| Error::storage())??;
        self.active = RouteJob::Accepted(admitted.session.id.clone());
        Ok(admitted)
    }

    pub(crate) async fn end(
        &mut self,
        store: &Arc<Store>,
        session_id: &str,
        reason: &'static str,
    ) -> Result<()> {
        if !matches!(self.active, RouteJob::Idle)
            && !matches!(&self.active, RouteJob::Accepted(sid) if sid == session_id)
        {
            return Err(Error::storage());
        }
        if let Some(failed) = self.failed.get(session_id) {
            // A later leg or shutdown must not rewrite the original command.
            if !matches!(store.routed_inbound_terminal(session_id), Ok(true)) {
                tracing::warn!(
                    original_reason = failed.reason,
                    "Routed End remains unsettled"
                );
                return Err(failed.error.clone());
            }
            self.failed.remove(session_id);
            return Ok(());
        }
        let store = store.clone();
        let sid = session_id.to_owned();
        self.active = RouteJob::Ending {
            sid: sid.clone(),
            reason,
            job: Service::spawn_session_worker(move || {
                store.end_routed_inbound_session(&sid, reason).map(|_| ())
            }),
        };
        self.wait_for_end().await
    }

    async fn wait_for_end(&mut self) -> Result<()> {
        let RouteJob::Ending { job, .. } = &mut self.active else {
            unreachable!()
        };
        let result = job.await.unwrap_or_else(|_| Err(Error::storage()));
        let RouteJob::Ending { sid, reason, .. } = std::mem::take(&mut self.active) else {
            unreachable!()
        };
        if let Err(error) = &result {
            self.failed.insert(
                sid,
                FailedEnd {
                    reason,
                    error: error.clone(),
                },
            );
        }
        result
    }

    pub(crate) fn require_settlement(&mut self, store: &Store) -> Result<()> {
        if !matches!(self.active, RouteJob::Idle) {
            return Err(Error::storage());
        }
        self.failed
            .retain(|sid, _| !matches!(store.routed_inbound_terminal(sid), Ok(true)));
        if let Some(failed) = self.failed.values().next() {
            return Err(failed.error.clone());
        }
        Ok(())
    }

    // Join only work already submitted. An End refusal is indexed by
    // original Session until final settlement below. An admission join
    // failure has no Session witness and must independently fail drain.
    pub(crate) async fn join_pending(&mut self, store: &Arc<Store>) -> Result<()> {
        let sid = match &mut self.active {
            RouteJob::Idle => return Ok(()),
            RouteJob::Ending { sid, .. } => {
                let original = sid.clone();
                let result = self.wait_for_end().await;
                return self.completed_end(&original, result);
            }
            RouteJob::Admitting(job) => {
                let result = job.await;
                self.active = RouteJob::Idle;
                match result.map_err(|_| Error::storage())? {
                    Ok(admitted) => admitted.session.id,
                    Err(_) => return Ok(()),
                }
            }
            RouteJob::Accepted(sid) => sid.clone(),
        };
        let result = self.end(store, &sid, "server-shutdown").await;
        self.completed_end(&sid, result)
    }

    fn completed_end(&self, sid: &str, result: Result<()>) -> Result<()> {
        if self.failed.contains_key(sid) {
            // Recheck once at the end of shutdown. Another authorized
            // command may still publish the original terminal state.
            return Ok(());
        }
        result
    }

    #[cfg(test)]
    pub(crate) async fn settle(&mut self, store: &Arc<Store>) -> Result<()> {
        self.join_pending(store).await?;
        self.require_settlement(store)
    }
}

/// Admit a transport connection only through its configured durable route.
/// SIP headers, SDP, caller ID and WebRTC offer fields never select authority.
pub(crate) async fn admit(
    orchestrator: &Arc<Orchestrator>,
    store: &Arc<Store>,
    routes: &InboundMediaRoutes,
    work: &mut RoutedWork,
    connection_id: ConnectionId,
    namespace: &str,
) -> Option<InboundBinding> {
    let transport = match orchestrator.connection_transport(&connection_id) {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(%connection_id, %error, "could not identify inbound media transport");
            return None;
        }
    };
    let route = match transport {
        Transport::Sip => routes.sip.as_ref(),
        Transport::WebRtc => routes.webrtc.as_ref(),
        _ => return None,
    };
    let Some(route) = route else {
        reject(orchestrator, connection_id, RejectReason::Forbidden).await;
        return None;
    };
    if transport == Transport::Sip && !store.takes_incoming_calls() {
        // A trunk without registration can still send calls here. The carrier
        // may try the original next.
        tracing::warn!(
            "Incoming SIP call refused. {}",
            crate::restored_copy::NOTICE
        );
        let reason = RejectReason::Custom {
            code: 503,
            phrase: "Service Unavailable".into(),
        };
        reject(orchestrator, connection_id, reason).await;
        return None;
    }
    let selected = if transport == Transport::WebRtc {
        match selected_browser_session(orchestrator, &connection_id) {
            Ok(value) => value,
            Err(_) => {
                reject(orchestrator, connection_id, RejectReason::Forbidden).await;
                return None;
            }
        }
    } else {
        None
    };
    if transport == Transport::WebRtc
        && selected.is_none()
        && configured_video_session(store, route).is_none()
        && !orchestrator
            .connection_principal(&connection_id)
            .is_ok_and(|principal| {
                !principal.is_expired() && principal.subject == route.credential_id
            })
    {
        reject(orchestrator, connection_id, RejectReason::Forbidden).await;
        return None;
    }
    let owns_session = selected.is_none() && route.session_id.is_none();
    let admitted = if let Some((cid, sid)) = selected.as_ref() {
        let principal = match orchestrator.connection_principal(&connection_id) {
            Ok(value) if !value.is_expired() => value,
            _ => {
                reject(orchestrator, connection_id, RejectReason::Forbidden).await;
                return None;
            }
        };
        store.authorize_selected_browser_video(&principal.subject, &browser_route(route), cid, sid)
    } else {
        match route.session_id.as_deref() {
            Some(session_id)
                if transport == Transport::WebRtc
                    && configured_video_session(store, route).is_some() =>
            {
                admit_video_participant(orchestrator, store, &connection_id, route, session_id)
            }
            Some(session_id) => store.admit_configured_session(
                &route.credential_id,
                &route.conversation_id,
                &route.assistant_identity_id,
                session_id,
            ),
            None => work.begin(store, route).await,
        }
    };
    let admitted = match admitted {
        Ok(value) => value,
        Err(error) => {
            tracing::warn!(
                code = error.code,
                "configured inbound media route was denied"
            );
            reject(orchestrator, connection_id, RejectReason::Forbidden).await;
            return None;
        }
    };
    // The route worker can outlive the principal checked before dispatch.
    if owns_session
        && transport == Transport::WebRtc
        && !orchestrator
            .connection_principal(&connection_id)
            .is_ok_and(|principal| {
                !principal.is_expired() && principal.subject == route.credential_id
            })
    {
        end_admission(work, store, &admitted.session.id, "media-authority-ended").await;
        reject(orchestrator, connection_id, RejectReason::Forbidden).await;
        return None;
    }
    let canonical_conversation = ConversationId::from_string(format!(
        "connect:{namespace}:{}",
        admitted.session.conversation_id
    ));
    let canonical_session =
        SessionId::from_string(format!("connect:{namespace}:{}", admitted.session.id));
    if orchestrator
        .project_external_session(
            canonical_conversation,
            canonical_session.clone(),
            TenantId::from_string(namespace),
            if admitted.session.media.iter().any(|kind| kind == "video") {
                SessionMedium::VoiceVideo
            } else {
                SessionMedium::Voice
            },
            [
                ParticipantId::from_string(&admitted.session.initiator_id),
                ParticipantId::from_string(&admitted.session.participant_id),
            ],
        )
        .is_err()
    {
        if owns_session {
            end_admission(work, store, &admitted.session.id, "media-projection-failed").await;
        }
        reject(orchestrator, connection_id, RejectReason::NotAcceptable).await;
        return None;
    }
    if let Err(error) = orchestrator
        .route_inbound_connection(
            connection_id.clone(),
            InboundAction::Accept {
                session_id: canonical_session,
                participant_id: ParticipantId::from_string(admitted.caller_identity_id),
            },
        )
        .await
    {
        tracing::warn!(%connection_id, %error, "could not accept routed inbound media connection");
        if owns_session {
            end_admission(work, store, &admitted.session.id, "media-admission-failed").await;
        }
        reject(orchestrator, connection_id, RejectReason::NotAcceptable).await;
        return None;
    }
    // The caller takes the binding into its Session inventory on this turn.
    work.active = RouteJob::Idle;
    Some(InboundBinding {
        credential_id: admitted.credential_id,
        session_id: admitted.session.id,
        owns_session,
    })
}

pub(crate) fn browser_route(
    route: &crate::config::InboundMediaRoute,
) -> connect_store::BrowserRoute {
    connect_store::BrowserRoute {
        credential_id: route.credential_id.clone(),
        binding: connect_protocol::BrowserBinding {
            conversation_id: route.conversation_id.clone(),
            participant_id: route.assistant_identity_id.clone(),
            session_id: route.session_id.clone(),
            signaling_url: String::new(),
        },
    }
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BrowserSessionSelection {
    conversation_id: String,
    session_id: String,
}
fn selected_browser_session(
    orchestrator: &Orchestrator,
    connection_id: &ConnectionId,
) -> connect_protocol::Result<Option<(String, String)>> {
    let principal = orchestrator
        .connection_principal(connection_id)
        .map_err(|_| connect_protocol::Error::forbidden())?;
    let context = orchestrator
        .take_inbound_context(connection_id, &principal)
        .map_err(|_| connect_protocol::Error::forbidden())?;
    let Some(context) = context else {
        return Ok(None);
    };
    let Some(hint) = context.routing_hint() else {
        return Ok(None);
    };
    let Some(selection) = hint
        .expose_secret()
        .strip_prefix("webrtc-session-selection-v1:")
    else {
        return Ok(None);
    };
    let selection: BrowserSessionSelection =
        serde_json::from_str(selection).map_err(|_| connect_protocol::Error::forbidden())?;
    Ok(Some((selection.conversation_id, selection.session_id)))
}

/// An accepted administrator-selected video Session opts into authenticated
/// participant joining. Its durable IDs remain fixed; SDP supplies no authority.
pub(crate) fn configured_video_session(
    store: &Store,
    route: &crate::config::InboundMediaRoute,
) -> Option<connect_protocol::Session> {
    let session = store
        .authorize_session_binding(&route.credential_id, route.session_id.as_deref()?)
        .ok()?;
    (session.conversation_id == route.conversation_id
        && session.participant_id == route.assistant_identity_id
        && session.media == ["audio", "video"])
    .then_some(session)
}

fn admit_video_participant(
    orchestrator: &Orchestrator,
    store: &Store,
    connection_id: &ConnectionId,
    route: &crate::config::InboundMediaRoute,
    session_id: &str,
) -> connect_protocol::Result<connect_store::RoutedInboundSession> {
    let principal = orchestrator
        .connection_principal(connection_id)
        .map_err(|_| connect_protocol::Error::forbidden())?;
    if principal.is_expired() {
        return Err(connect_protocol::Error::forbidden());
    }
    let actor = store.revalidate(&principal.subject)?;
    let session = store.authorize_session_binding(&actor.credential_id, session_id)?;
    if session.conversation_id != route.conversation_id
        || session.participant_id != route.assistant_identity_id
        || session.media != ["audio", "video"]
    {
        return Err(connect_protocol::Error::forbidden());
    }
    Ok(connect_store::RoutedInboundSession {
        session,
        credential_id: actor.credential_id,
        caller_identity_id: actor.identity_id,
    })
}

async fn end_admission(
    work: &mut RoutedWork,
    store: &Arc<Store>,
    session_id: &str,
    reason: &'static str,
) {
    if let Err(error) = work.end(store, session_id, reason).await {
        tracing::error!(
            code = error.code,
            %session_id,
            "could not terminate failed inbound media admission"
        );
    }
}

async fn reject(
    orchestrator: &Arc<Orchestrator>,
    connection_id: ConnectionId,
    reason: RejectReason,
) {
    let _ = orchestrator
        .route_inbound_connection(connection_id, InboundAction::Reject { reason })
        .await;
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn cancelled_route_wait_joins_the_original_end_and_preserves_its_failure() {
    use futures_util::FutureExt;
    let dir = tempfile::tempdir().unwrap();
    let store =
        Arc::new(Store::initialize(&dir.path().join("route.sqlite"), Default::default()).unwrap());
    let (release, original) = tokio::sync::oneshot::channel();
    let mut work = RoutedWork {
        active: RouteJob::Ending {
            sid: "original".into(),
            reason: "media-leg-ended",
            job: Service::spawn_session_worker(move || {
                original.blocking_recv().unwrap();
                Err(Error::forbidden())
            }),
        },
        ..Default::default()
    };
    assert!(work.wait_for_end().now_or_never().is_none());
    assert!(work.settle(&store).now_or_never().is_none());
    assert!(work
        .end(&store, "unrelated", "server-shutdown")
        .await
        .is_err());
    release.send(()).unwrap();
    work.join_pending(&store).await.unwrap();
    assert_eq!(
        work.require_settlement(&store).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(work.settle(&store).await.unwrap_err().code, "forbidden");
    assert_eq!(work.failed["original"].reason, "media-leg-ended");
    assert_eq!(work.settle(&store).await.unwrap_err().code, "forbidden");
    assert_eq!(
        work.end(&store, "original", "server-shutdown")
            .await
            .unwrap_err()
            .code,
        "forbidden"
    );
    assert_eq!(work.failed["original"].reason, "media-leg-ended");
}
