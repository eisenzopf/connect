//! Canonical Session lifecycle commands share durable policy and receipts.
use crate::{Service, StoreInvocationAuthority};
use connect_protocol::{session_control::*, Error, Result};
use rvoip_uctp::v2::{Envelope, Payload, Scope};
pub(crate) fn terminal(state: &str) -> bool {
    matches!(state, "ended" | "rejected" | "cancelled" | "failed")
}

pub(crate) fn correlated_cancel(e: &Envelope) -> bool {
    matches!(e.payload(), Payload::SessionCancel(_))
        && e.scope(Scope::Reply).is_some()
        && e.scope(Scope::Operation).is_some()
}

pub(crate) fn command(e: &Envelope) -> Result<Option<Request>> {
    let (action, by) = match e.payload() {
        Payload::SessionInvite(v) => (
            Action::Invite {
                participants: v.to.iter().map(|id| id.as_str().into()).collect(),
                medium: v.medium.clone(),
                intent: v.intent.clone(),
                capabilities: v.capabilities_offer.clone(),
            },
            v.r#from.as_ref(),
        ),
        Payload::SessionAccept(v) => (
            Action::Accept {
                capabilities: v.capabilities_answer.clone(),
            },
            v.by.as_ref(),
        ),
        Payload::SessionReject(v) => (
            Action::Reject {
                reason_code: v.reason_code,
                reason: v.reason.clone(),
            },
            v.by.as_ref(),
        ),
        Payload::SessionCancel(v) => (
            Action::Cancel {
                reason_code: v.reason_code,
                reason: v.reason.clone(),
            },
            v.by.as_ref(),
        ),
        Payload::SessionEnd(v) => (
            Action::End {
                reason_code: v.reason_code,
                reason: v.reason.clone(),
            },
            v.by.as_ref(),
        ),
        Payload::SessionUpdate(v) => {
            use rvoip_uctp::v2::payloads::SessionUpdate;
            (
                match v {
                    SessionUpdate::ParticipantLeave { participant_id } => Action::Leave {
                        participant_id: participant_id.as_str().into(),
                    },
                    SessionUpdate::RoleChange {
                        participant_id,
                        role,
                    } => Action::Role {
                        participant_id: participant_id.as_str().into(),
                        role: role.clone(),
                    },
                    SessionUpdate::MediumUpgrade { media } => Action::Upgrade {
                        media: media
                            .iter()
                            .map(|kind| {
                                serde_json::to_value(kind)
                                    .ok()
                                    .and_then(|v| v.as_str().map(str::to_owned))
                                    .ok_or_else(Error::storage)
                            })
                            .collect::<Result<_>>()?,
                    },
                    SessionUpdate::CodecRenegotiate { codec_preferences } => Action::Renegotiate {
                        codec_preferences: codec_preferences.clone(),
                    },
                },
                None,
            )
        }
        _ => return Ok(None),
    };
    if (e.scope(Scope::Reply).is_some() && !correlated_cancel(e))
        || e.scope(Scope::Connection).is_some()
    {
        return Err(Error::new(
            "invalid-request",
            "Unexpected Session resource assertion",
        ));
    }
    let required = |scope| {
        e.scope(scope)
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-request", "Missing Session resource assertion"))
    };
    let mut request = Request {
        operation_id: required(Scope::Operation)?,
        conversation_id: required(Scope::Conversation)?,
        session_id: required(Scope::Session)?,
        by_participant: by.map(|id| id.as_str().into()),
        expected_revision: e.expected_revision(),
        action,
    };
    request.normalize()?;
    Ok(Some(request))
}
use crate::session_runtime::membership_journal::host;
use connect_protocol::transitions::OperationRecord;
use connect_session_runtime::membership::PendingInvitation;
use std::sync::Arc;

impl Service {
    /// Complete recovery before the server exposes its listeners.
    pub async fn activate_session_journal(&self) -> Result<()> {
        self.canonical_runtime
            .get()
            .ok_or_else(Error::storage)?
            .activate_memberships()
            .await
    }

    /// One admission and receipt path for signed peers, HTTP, local commands
    /// and replies captured by a delivery worker.
    pub(crate) async fn runtime_session_command(
        &self,
        credential: String,
        request: Request,
        authority: Option<StoreInvocationAuthority>,
        pending: Option<PendingInvitation>,
        current: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<(OperationRecord, connect_store::PeerSessionProjection)> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let result = runtime
            .run_member_command(credential, request, authority, pending, current)
            .await?;
        Ok(result)
    }

    pub(crate) async fn canonical_session_held(
        &self,
        credential: String,
        request: Request,
        authority: Option<StoreInvocationAuthority>,
        peer: Option<Arc<rvoip_core::peer_admission::PeerAdmission>>,
        principal: Option<rvoip_core::AuthenticatedPrincipal>,
    ) -> Result<OperationRecord> {
        self.session_until(credential, request, authority, peer, principal, None)
            .await
    }

    pub(crate) async fn session_until(
        &self,
        credential: String,
        request: Request,
        authority: Option<StoreInvocationAuthority>,
        peer: Option<Arc<rvoip_core::peer_admission::PeerAdmission>>,
        principal: Option<rvoip_core::AuthenticatedPrincipal>,
        expires: Option<i64>,
    ) -> Result<OperationRecord> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let explicit_end = matches!(request.action, Action::End { .. });
        let (record, projection) = self
            .runtime_session_command(
                credential,
                request,
                authority.as_ref().map(StoreInvocationAuthority::retained),
                None,
                move || expires.is_none_or(|t| chrono::Utc::now().timestamp() < t),
            )
            .await?;
        if let Some(held) = authority {
            if let (Some(peer), Some(principal)) = (peer, principal) {
                runtime.attach(&projection, &principal, peer, held)?;
            }
        } else if projection.present && !terminal(&projection.session.state) {
            let tenant = runtime
                .membership_writer()?
                .host
                .tenant(&projection.session.conversation_id)
                .await?;
            runtime.project_session_container(&projection, &tenant)?;
        }
        if terminal(&projection.session.state) {
            let session = &projection.session;
            runtime.terminal_session(&session.conversation_id, &session.id);
            runtime
                .consultation_audiences
                .lock()
                .map_err(|_| Error::storage())?
                .retain(|_, a| a.session != session.id);
            let sid = rvoip_core::ids::SessionId::from_string(session.id.clone());
            if !explicit_end
                && runtime.core.session(&sid).is_some_and(|room| {
                    room.try_read().is_ok_and(|s| {
                        matches!(
                            s.state,
                            rvoip_core::SessionState::Initiating | rvoip_core::SessionState::Active
                        )
                    })
                })
            {
                runtime
                    .core
                    .end_session(sid, rvoip_core::adapter::EndReason::Normal)
                    .await
                    .map_err(|_| Error::storage())?;
            }
        }
        Ok(record)
    }

    pub(crate) async fn runtime_session_status(
        &self,
        credential: &str,
        identity: &str,
        claim: &connect_store::PeerOperationClaim,
        authority: Option<&StoreInvocationAuthority>,
    ) -> Result<Option<OperationRecord>> {
        use connect_protocol::transitions::OperationAction;
        let Some(runtime) = self.canonical_runtime.get() else {
            return Ok(None);
        };
        runtime.activate_memberships().await?;
        let operation = match &claim.action {
            OperationAction::Get { operation_id } => operation_id,
            OperationAction::Cancel {
                target_operation_id,
                ..
            }
            | OperationAction::Reconcile {
                target_operation_id,
                ..
            } => target_operation_id,
        };
        let Some(record) = runtime.session_operation(identity, operation) else {
            return Ok(None);
        };
        if !matches!(&claim.action, OperationAction::Get { .. }) {
            return Err(Error::new("conflict", "Session command is already settled"));
        }
        let store = self.store.clone();
        let credential = credential.to_owned();
        let authority = authority.map(StoreInvocationAuthority::retained);
        let query = claim.clone();
        let proof = tokio::task::spawn_blocking(move || {
            let peer = authority
                .as_ref()
                .map(|a| a.peer_guard().ok_or_else(Error::forbidden))
                .transpose()?;
            let cid = record
                .conversation_id
                .as_deref()
                .ok_or_else(Error::storage)?;
            let sid = record.session_id.as_deref().ok_or_else(Error::storage)?;
            store.runtime_session_get_member(&credential, &query, cid, sid, peer)
        })
        .await
        .map_err(|_| Error::storage())??;
        let writer = runtime.membership_writer()?;
        if !writer.views.allows_read(identity, operation, &proof.actor) {
            return Err(Error::forbidden());
        }
        let directory = writer.activate(runtime, proof.directory()).await?;
        let result = writer
            .views
            .authorized_operation(&directory, &host::actor(&proof)?, operation)
            .map_err(host::refused)?;
        if !proof.current() {
            return Err(Error::forbidden());
        }
        Ok(Some(result))
    }
}

#[cfg(test)]
mod http_projection_tests {
    use super::*;
    #[tokio::test]
    async fn ordinary_http_decision_projects_a_checked_empty_core_under_its_existing_fence() {
        let directory = tempfile::tempdir().expect("fixture");
        let store = std::sync::Arc::new(
            connect_store::Store::initialize(
                &directory.path().join("state.sqlite3"),
                Default::default(),
            )
            .expect("store"),
        );
        let owner = store.create_identity("owner").expect("owner").id;
        let other = store.create_identity("phone").expect("phone").id;
        let key = store
            .issue(
                &owner,
                connect_store::Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .expect("key");
        let connect_protocol::Outcome::Conversation(room) = store
            .execute(
                &key.id,
                &connect_protocol::Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        other.clone(),
                    ]),
                },
            )
            .expect("room")
        else {
            panic!("room")
        };
        let target = room
            .participants
            .iter()
            .find(|p| p.identity_id == other)
            .expect("target")
            .participant_id
            .clone();
        let service = Service::new(store);
        service.install_canonical_runtime().expect("runtime");
        let request = Request {
            operation_id: "http-invite".into(),
            conversation_id: room.id.clone(),
            session_id: "http-session".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![target],
                medium: "voice".into(),
                intent: "phone-callback".into(),
                capabilities: serde_json::json!({"audio":["g.711-mu"]}),
            },
        };
        let receipt = service
            .canonical_session_held(key.id.clone(), request.clone(), None, None, None)
            .await
            .expect("HTTP admission");
        assert_eq!(
            receipt.state,
            connect_protocol::transitions::OperationState::Completed
        );
        let runtime = service.canonical_runtime.get().expect("runtime");
        let sid = rvoip_core::ids::SessionId::from_string("http-session".to_owned());
        assert_eq!(
            runtime
                .core
                .participant_revision(&sid)
                .expect("checked coordinator"),
            1
        );
        assert_eq!(
            runtime
                .core
                .participant_capacity(&sid)
                .expect("empty capacity"),
            (0, 0)
        );
        let actual = runtime.core.session(&sid).expect("same Session");
        {
            let actual = actual.read().expect("Session");
            assert!(actual.participants.is_empty());
            assert!(actual.connections.is_empty());
        }
        assert_eq!(
            service
                .canonical_runtime_snapshot()
                .expect("snapshot")
                .physical_peers,
            0
        );
        assert_eq!(
            service
                .canonical_session_held(key.id.clone(), request, None, None, None)
                .await
                .expect("replay"),
            receipt
        );
        assert_eq!(
            runtime
                .core
                .participant_revision(&sid)
                .expect("same coordinator"),
            1
        );
        service.drain_canonical_runtime().await.unwrap();
    }

    #[cfg(feature = "test-support")]
    #[tokio::test]
    async fn actual_model_busy_scalar_wait_yields_and_initializer_keeps_live_terminal_and_missing_distinct(
    ) {
        let directory = tempfile::tempdir().expect("fixture");
        let store = std::sync::Arc::new(
            connect_store::Store::initialize(
                &directory.path().join("state.sqlite3"),
                Default::default(),
            )
            .expect("store"),
        );
        let owner = store.create_identity("owner").expect("owner").id;
        let other = store.create_identity("phone").expect("phone").id;
        let key = store
            .issue(
                &owner,
                connect_store::Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .expect("key");
        let connect_protocol::Outcome::Conversation(room) = store
            .execute(
                &key.id,
                &connect_protocol::Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        other.clone(),
                    ]),
                },
            )
            .expect("room")
        else {
            panic!("room")
        };
        let target = room
            .participants
            .iter()
            .find(|p| p.identity_id == other)
            .expect("target")
            .participant_id
            .clone();
        let service = Service::new(store);
        service.install_canonical_runtime().expect("runtime");
        let request = Request {
            operation_id: "http-invite".into(),
            conversation_id: room.id.clone(),
            session_id: "http-session".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![target],
                medium: "voice".into(),
                intent: "phone-callback".into(),
                capabilities: serde_json::json!({"audio":["g.711-mu"]}),
            },
        };
        let receipt = service
            .canonical_session_held(key.id.clone(), request.clone(), None, None, None)
            .await
            .expect("HTTP admission");
        assert_eq!(
            receipt.state,
            connect_protocol::transitions::OperationState::Completed
        );
        let runtime = service.canonical_runtime.get().unwrap().clone();
        let sid = rvoip_core::ids::SessionId::from_string("http-session");
        let missing = rvoip_core::ids::SessionId::from_string("never-projected-session");
        assert!(!runtime
            .core
            .try_participant_control_enabled(&missing)
            .unwrap());
        assert!(runtime.core.try_participant_control_enabled(&sid).unwrap());
        let (same, projection, held) = service
            .store
            .execute_session_control_projection(&key.id, request)
            .unwrap();
        assert_eq!(same, receipt);
        let projection = projection.unwrap();
        drop(held); // Never reacquire Store authority beneath the replay writer.
        let actor = service.store.revalidate(&key.id).unwrap();
        let principal = crate::authentication::StoreValidator::canonical(service.store.clone())
            .principal(actor)
            .unwrap();
        struct ModelHolder {
            release: Option<std::sync::mpsc::Sender<()>>,
            owner: Option<std::thread::JoinHandle<bool>>,
        }
        impl ModelHolder {
            fn release(&mut self) {
                self.release.take().unwrap().send(()).unwrap();
            }
            fn close(&mut self) -> bool {
                self.owner.take().is_some_and(|owner| owner.join().unwrap())
            }
        }
        impl Drop for ModelHolder {
            fn drop(&mut self) {
                if let Some(release) = self.release.take() {
                    let _ = release.send(());
                }
                if let Some(owner) = self.owner.take() {
                    let _ = owner.join();
                }
            }
        }
        let (entered, ready) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel();
        let owner = runtime.core.clone();
        let held_sid = sid.clone();
        let owner = std::thread::spawn(move || {
            owner
                .with_participant_model_state_exclusion_for_test(&held_sid, || {
                    entered.send(()).unwrap();
                    released
                        .recv_timeout(std::time::Duration::from_secs(3))
                        .is_ok()
                })
                .unwrap()
        });
        let mut holder = ModelHolder {
            release: Some(release),
            owner: Some(owner),
        };
        ready
            .recv_timeout(std::time::Duration::from_secs(3))
            .unwrap();
        assert!(matches!(
            runtime.core.try_participant_revision(&sid),
            Err(
                rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
                    rvoip_core::staged_streams::StreamControlError::MetadataBusy
                )
            )
        ));
        assert!(
            runtime.core.try_participant_control_enabled(&sid).unwrap(),
            "existence must not read the held live model or initialize another coordinator"
        );
        runtime
            .project_session_container(&projection, principal.tenant.as_deref().unwrap())
            .unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let until = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        let stopped = tokio_util::sync::CancellationToken::new();
        stopped.cancel();
        assert_eq!(
            runtime
                .participant_revision_until(&sid, until, &stopped)
                .await
                .unwrap_err()
                .code,
            "forbidden"
        );
        assert_eq!(
            runtime
                .participant_revision_until(&sid, tokio::time::Instant::now(), &cancel)
                .await
                .unwrap_err()
                .code,
            "forbidden"
        );
        let heartbeat = std::sync::atomic::AtomicUsize::new(0);
        let scalar = runtime.participant_revision_until(&sid, until, &cancel);
        let healthy = async {
            tokio::task::yield_now().await;
            assert!(matches!(
                runtime.core.try_participant_revision(&sid),
                Err(
                    rvoip_core::orchestrator::participant_control::ParticipantControlError::Media(
                        rvoip_core::staged_streams::StreamControlError::MetadataBusy
                    )
                )
            ));
            heartbeat.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            holder.release();
        };
        let (revision, ()) = tokio::join!(scalar, healthy);
        assert_eq!(revision.unwrap(), 1);
        assert_eq!(heartbeat.load(std::sync::atomic::Ordering::Acquire), 1);
        assert!(
            holder.close(),
            "original actual holder must be released by concurrent async work, never by its fuse"
        );
        assert_eq!(
            runtime.core.try_participant_revision(&sid).unwrap(),
            1,
            "same original coordinator, no enable/admit replay"
        );
        runtime
            .core
            .end_session(sid.clone(), rvoip_core::adapter::EndReason::Normal)
            .await
            .unwrap();
        let terminal = runtime.core.participant_revision(&sid).unwrap();
        assert!(
            runtime.core.try_participant_control_enabled(&sid).unwrap(),
            "actual terminal scalar is not missing and cannot reinitialize"
        );
        assert_eq!(
            runtime.core.try_participant_revision(&sid).unwrap(),
            terminal
        );
        assert!(!runtime
            .core
            .try_participant_control_enabled(&missing)
            .unwrap());
        service.drain_canonical_runtime().await.unwrap();
    }
}

impl crate::canonical_runtime::Runtime {
    pub(crate) async fn run_member_command(
        self: &Arc<Self>,
        credential: String,
        mut request: Request,
        authority: Option<StoreInvocationAuthority>,
        pending: Option<PendingInvitation>,
        current: impl FnOnce() -> bool + Send + 'static,
    ) -> Result<(OperationRecord, connect_store::PeerSessionProjection)> {
        request.normalize()?;
        let runtime = self;
        runtime.activate_memberships().await?;
        let writer = runtime.membership_writer()?;
        let store = self.media.store.clone();
        let signed = authority.is_some();
        let checked = request.clone();
        let proof = tokio::task::spawn_blocking(move || {
            let peer = authority
                .as_ref()
                .map(|a| a.peer_guard().ok_or_else(Error::forbidden))
                .transpose()?;
            store
                .admit_runtime_session(&credential, &checked, peer)
                .map(Arc::new)
        })
        .await
        .map_err(|_| Error::storage())??;
        let directory = writer.activate(runtime, proof.directory()).await?;
        let pending = if signed
            && pending.is_none()
            && matches!(
                request.action,
                Action::Accept { .. } | Action::Reject { .. }
            )
            && writer
                .views
                .operation(&proof.actor.identity_id, &request.operation_id)
                .is_none()
        {
            Some(
                writer
                    .delivery
                    .pending(writer, &request.session_id, &proof.actor.identity_id, None)
                    .map_err(host::refused)?,
            )
        } else {
            pending
        };
        let resolved = proof.resolved_request(&request)?;
        let original_request = (resolved != request).then_some(request);
        let request = resolved;
        let mut admission = writer.admission(
            directory.clone(),
            &proof,
            &request,
            pending,
            self.media.store.limits().request_timeout_ms,
        )?;
        admission.original_request = original_request;
        let session_k = admission.session_k;
        let actor = admission.actor.clone();
        if !writer
            .views
            .allows(&directory, session_k, &proof.actor, &request)
        {
            return Err(Error::forbidden());
        }
        writer.views.validate_media(&admission, &request)?;
        let operation = request.operation_id.clone();
        let check = proof.clone();
        let held = proof.clone();
        let host = writer.host.clone();
        let stop = runtime.stop.clone();
        let policy = matches!(request.action, Action::Renegotiate { .. })
            .then(|| (Arc::downgrade(runtime), tokio::runtime::Handle::current()));
        let ending = matches!(request.action, Action::End { .. });
        let deadline = writer
            .clock
            .checked_add(std::time::Duration::from_millis(admission.deadline))
            .ok_or_else(Error::storage)?;
        let owned = runtime.clone();
        let apply = async move {
            let writer = owned.membership_writer()?;
            writer
                .execute(
                    admission,
                    request,
                    move || !stop.is_cancelled() && check.current() && current(),
                    move |slot, decision| {
                        host.dispatch(slot, decision);
                        if let Some((runtime, handle)) = policy {
                            if let Some(runtime) = runtime.upgrade() {
                                let _entered = handle.enter();
                                runtime.issue_codec_jobs(held);
                            }
                        }
                    },
                )
                .await
                .map_err(host::refused)
        };
        if ending {
            // A dropped HTTP or peer waiter must not abandon a fenced owner.
            let (tx, rx) = tokio::sync::oneshot::channel();
            runtime.spawn_native_control(async move {
                let _ = tx.send(apply.await);
            })?;
            tokio::time::timeout_at(deadline, rx)
                .await
                .map_err(|_| Error::new("unavailable", "Session shutdown is still pending"))?
                .map_err(|_| Error::storage())??;
        } else {
            apply.await?;
        }
        let result = writer
            .views
            .result(&directory, session_k, &actor, &operation)
            .map_err(host::refused)?;
        Ok(result)
    }
}
