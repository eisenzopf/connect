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
use crate::session_runtime::membership_journal::{host, Silences};
use connect_protocol::transitions::OperationRecord;
use connect_session_runtime::membership::PendingInvitation;
use std::sync::Arc;

impl Service {
    /// Complete recovery before the server exposes its listeners.
    pub async fn activate_session_journal(&self) -> Result<()> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        runtime.activate_memberships().await?;
        crate::session_signal::listen(runtime)
    }

    /// One admission and receipt path for signed peers, HTTP, local commands
    /// and replies captured by a delivery worker.
    pub(crate) async fn runtime_session_command(
        &self,
        credential: String,
        request: Request,
        authority: Option<StoreInvocationAuthority>,
        pending: Option<PendingInvitation>,
        current: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Result<(OperationRecord, connect_store::PeerSessionProjection)> {
        let runtime = self.canonical_runtime.get().ok_or_else(Error::storage)?;
        let result = runtime
            .run_member_command(credential, request, authority, pending, current, false)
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
            let namespace = runtime
                .membership_writer()?
                .host
                .projection_namespace(&projection.session.conversation_id)
                .await?;
            runtime.project_session_container(&projection, namespace.as_str())?;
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

    #[cfg(test)]
    pub(crate) async fn runtime_session_status(
        &self,
        credential: &str,
        identity: &str,
        claim: &connect_store::PeerOperationClaim,
        authority: Option<&StoreInvocationAuthority>,
    ) -> Result<Option<OperationRecord>> {
        self.runtime_session_status_held(
            credential,
            identity,
            claim,
            authority,
            &mut Default::default(),
        )
        .await
    }

    pub(crate) async fn runtime_session_status_held(
        &self,
        credential: &str,
        identity: &str,
        claim: &connect_store::PeerOperationClaim,
        authority: Option<&StoreInvocationAuthority>,
        http: &mut crate::canonical_http::ReplyAuthority,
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
        if let Some(record) = runtime.close_operation(identity, operation, claim)? {
            return self
                .read_close_operation(credential, claim, authority, record, http)
                .await
                .map(Some);
        }
        let route = runtime.codec_book.route(identity, operation)?;
        let record = match &route {
            Some(route) => route.record()?,
            None => {
                let Some(record) = runtime.session_operation(identity, operation) else {
                    return Ok(None);
                };
                record
            }
        };
        let aggregate = route.is_some();
        let store = self.store.clone();
        let credential = credential.to_owned();
        let http_reply = authority.is_none();
        let authority = authority.map(StoreInvocationAuthority::retained);
        let query = claim.clone();
        let admission = http.credential.clone();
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
            if matches!(&query.action, OperationAction::Get { .. }) {
                if let Some(admission) = admission {
                    if peer.is_some() {
                        return Err(Error::forbidden());
                    }
                    store.runtime_http_session_get(&admission, &credential, &query, cid, sid)
                } else {
                    store.runtime_session_get_member(&credential, &query, cid, sid, peer)
                }
            } else if aggregate {
                store.runtime_codec_cancel_member(&credential, &query, cid, sid, peer)
            } else if record.state.terminal() {
                store.admit_settled_session_decision(&credential, &query, cid, sid, peer)
            } else {
                Err(Error::forbidden())
            }
        })
        .await
        .map_err(|_| Error::storage())??;
        let writer = runtime.membership_writer()?;
        if http_reply && matches!(&claim.action, OperationAction::Get { .. }) {
            http.session = Some(proof.clone());
        }
        let source = route
            .as_ref()
            .map_or(operation.as_str(), |route| route.policy());
        if !writer.views.allows_read(identity, source, &proof.actor) {
            return Err(Error::forbidden());
        }
        let directory = writer.activate(runtime, proof.directory()).await?;
        if let Some(route) = route {
            let (policy, projection) = writer
                .views
                .result(
                    &directory,
                    route.subject(),
                    &host::actor(&proof)?,
                    route.policy(),
                )
                .map_err(host::refused)?;
            let (cid, sid) = route.scope();
            if !projection.present
                || !proof.current()
                || policy.conversation_id.as_deref() != Some(cid)
                || policy.session_id.as_deref() != Some(sid)
                || crate::session_runtime::membership_journal::projection::control(&policy)?
                    .codec_reconciliation
                    != Some(route.reference())
            {
                return Err(Error::forbidden());
            }
            let current = writer.views.codec_member_fence(
                directory,
                route.subject(),
                &projection.actor,
                projection.session.topology_revision,
            );
            return match &claim.action {
                OperationAction::Get { .. } => {
                    let observed = route.record()?;
                    if !current() || !proof.current() {
                        return Err(Error::forbidden());
                    }
                    Ok(Some(observed))
                }
                OperationAction::Cancel { .. } => route
                    .cancel(runtime.clone(), claim.clone(), proof, Arc::new(current))
                    .await
                    .map(Some),
                _ => Err(Error::forbidden()),
            };
        }
        let result = writer
            .views
            .authorized_operation(&directory, &host::actor(&proof)?, operation)
            .map_err(host::refused)?;
        if !proof.current() {
            return Err(Error::forbidden());
        }
        // Completed Session commands have no cancel or reconcile transition.
        // Only a current, authorized target lookup may reveal that refusal.
        if !matches!(&claim.action, OperationAction::Get { .. }) {
            return Err(Error::new("conflict", "Session command is already settled"));
        }
        Ok(Some(result))
    }
}

#[cfg(test)]
mod http_projection_tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn settled_session_decisions_require_current_http_target_access() {
        use crate::session_runtime::durable_open::TestStore;
        use connect_protocol::transitions::{OperationAction, ReconcileOutcome};
        use connect_store::{PeerOperationClaim, Scope};

        let directory = tempfile::tempdir().unwrap();
        let world = TestStore::create(&directory.path().join("settled.sqlite"));
        let issue = |operations: &[&str], recipients: &[&str]| {
            let scope = Scope {
                operations: operations.iter().map(|s| s.to_string()).collect(),
                recipients: recipients.iter().map(|s| s.to_string()).collect(),
            };
            world
                .store
                .issue(&world.owner, scope, chrono::Utc::now().timestamp() + 600)
                .unwrap()
                .id
        };
        let verbs = ["session.invite", "operation.cancel", "operation.reconcile"];
        let authorized = issue(&verbs, &["*"]);
        let missing_verb = issue(&["session.invite", "operation.get"], &["*"]);
        let missing_original = issue(&verbs[1..], &["*"]);
        let missing_recipient = issue(&verbs, &[]);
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
        let invite = Request {
            operation_id: "invite".into(),
            conversation_id: world.conversation.clone(),
            session_id: "session".into(),
            by_participant: None,
            expected_revision: None,
            action: Action::Invite {
                participants: vec![guest.member.participant_id.clone()],
                medium: "voice".into(),
                intent: "conference".into(),
                capabilities: serde_json::json!({"audio":["opus"]}),
            },
        };
        let (saved, _) = service
            .runtime_session_command(world.key.clone(), invite, None, None, || true)
            .await
            .unwrap();
        let mut claim = PeerOperationClaim {
            action: OperationAction::Get {
                operation_id: "invite".into(),
            },
            conversation_id: saved.conversation_id.clone(),
            session_id: saved.session_id.clone(),
            connection_id: None,
        };
        for action in [
            OperationAction::Cancel {
                operation_id: "cancel".into(),
                target_operation_id: "invite".into(),
                reason: None,
            },
            OperationAction::Reconcile {
                operation_id: "reconcile".into(),
                target_operation_id: "invite".into(),
                outcome: ReconcileOutcome::Completed,
                evidence_id: "evidence".into(),
                release: None,
            },
        ] {
            claim.action = action;
            for (key, code) in [
                (&missing_verb, "forbidden"),
                (&missing_original, "forbidden"),
                (&missing_recipient, "forbidden"),
                (&authorized, "conflict"),
            ] {
                let error = service
                    .runtime_session_status(key, &world.owner, &claim, None)
                    .await
                    .unwrap_err();
                assert_eq!(error.code, code);
            }
            let mut unrelated = claim.clone();
            unrelated.session_id = Some("unrelated".into());
            let error = service
                .runtime_session_status(&authorized, &world.owner, &unrelated, None)
                .await
                .unwrap_err();
            assert_eq!(error.code, "forbidden");
        }
        claim.action = OperationAction::Get {
            operation_id: "invite".into(),
        };
        let current = service
            .runtime_session_status(&world.key, &world.owner, &claim, None)
            .await
            .unwrap();
        assert_eq!(current, Some(saved.clone()));
        let admin = world.store.revalidate(&world.key).unwrap();
        let token = world
            .store
            .issue(
                &world.owner,
                Scope::operator(),
                chrono::Utc::now().timestamp() + 600,
            )
            .unwrap();
        let get = || {
            Envelope::from_value(serde_json::json!({
                "v":2,"type":"operation.get","id":"status","ts":chrono::Utc::now(),
                "cid":world.conversation,"sid":"session","payload":{"operation_id":"invite"}
            }))
            .unwrap()
        };
        for _ in 0..2 {
            let binding =
                crate::StoreValidator::admit_http(world.store.clone(), token.token.clone())
                    .await
                    .unwrap();
            assert!(binding.http.is_some());
            let (code, batch) = service
                .execute_canonical_http(binding, get())
                .await
                .unwrap();
            assert_eq!(code, 200);
            assert_eq!(batch.envelopes[0]["type"], "operation.updated");
            assert_eq!(batch.envelopes[0]["payload"]["record_id"], saved.record_id);
        }
        let revoked = crate::StoreValidator::admit_http(world.store.clone(), token.token.clone())
            .await
            .unwrap();
        world.store.revoke(&admin, &token.id).unwrap();
        assert!(service
            .execute_canonical_http(revoked, get())
            .await
            .is_err());
        assert!(
            crate::StoreValidator::admit_http(world.store.clone(), token.token)
                .await
                .is_err()
        );
        service.drain_canonical_runtime().await.unwrap();
    }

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
        let service = Service::new(store.clone());
        service.install_canonical_runtime().expect("runtime");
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
        let cid = rvoip_core::ids::ConversationId::from_string(room.id.clone());
        let projected = runtime
            .core
            .conversation(&cid)
            .expect("projected Conversation");
        assert_eq!(
            projected.read().expect("Conversation").tenant_id.as_str(),
            service.store.installation_id().unwrap(),
            "HTTP and signed Session commands must address the same Core Conversation",
        );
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

    /// A command reads its call, waits, and the call ends meanwhile. Core
    /// forgets it after many more ends, and the command must not bring it back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_command_that_waited_cannot_bring_a_forgotten_call_back() {
        use rvoip_core::ids;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("state.sqlite3");
        let store = connect_store::Store::initialize(&path, Default::default()).unwrap();
        let store = std::sync::Arc::new(store);
        let owner = store.create_identity("owner").unwrap().id;
        let other = store.create_identity("phone").unwrap().id;
        let until = chrono::Utc::now().timestamp() + 600;
        let key = store.issue(&owner, connect_store::Scope::operator(), until);
        let key = key.unwrap().id;
        let service = crate::session_runtime::durable_open::test_session_host(store).await;
        let create = connect_protocol::Operation::Create {
            request_id: "room".into(),
            request: connect_protocol::conversations::CreateRequest::persistent(
                vec![other.clone()],
            ),
        };
        let connect_protocol::Outcome::Conversation(room) =
            service.execute(key.clone(), create).await.unwrap()
        else {
            panic!("room")
        };
        let mut people = room.participants.iter();
        let target = people.find(|p| p.identity_id == other).unwrap();
        let command = |call: &str, name: &str, revision, action| Request {
            operation_id: format!("{call}-{name}"),
            conversation_id: room.id.clone(),
            session_id: call.into(),
            by_participant: None,
            expected_revision: revision,
            action,
        };
        let invite = Action::Invite {
            participants: vec![target.participant_id.clone()],
            medium: "voice".into(),
            intent: "phone-callback".into(),
            capabilities: serde_json::json!({"audio":["g.711-mu"]}),
        };
        let ring = invite.clone();
        let invite = command("over", "invite", None, invite);
        service
            .canonical_session_held(key.clone(), invite.clone(), None, None, None)
            .await
            .unwrap();
        let runtime = service.canonical_runtime.get().unwrap().clone();
        let (_, waited) = service
            .runtime_session_command(key.clone(), invite, None, None, || true)
            .await
            .unwrap();
        let actor = service.store.revalidate(&key).unwrap();
        let validator = crate::authentication::StoreValidator::canonical(service.store.clone());
        let tenant = validator.principal(actor).unwrap().tenant.unwrap();
        runtime.project_session_container(&waited, &tenant).unwrap();

        let over = Action::End {
            reason_code: 200,
            reason: "over".into(),
        };
        service
            .canonical_session_held(
                key.clone(),
                command("over", "end", Some(0), over.clone()),
                None,
                None,
                None,
            )
            .await
            .unwrap();
        let core = &runtime.core;
        let known = |sid: &str| core.session(&ids::SessionId::from_string(sid)).is_some();
        let mut later = 0;
        while known("over") {
            assert!(later < 5_000, "Core keeps every ended Session");
            let sid = ids::SessionId::from_string(format!("later-{later}"));
            core.project_external_session(
                ids::ConversationId::from_string(room.id.clone()),
                sid.clone(),
                ids::TenantId::from_string(tenant.clone()),
                rvoip_core::session::SessionMedium::Mixed,
                [],
            )
            .unwrap();
            core.end_session(sid, rvoip_core::adapter::EndReason::Normal)
                .await
                .unwrap();
            later += 1;
        }
        let refused = runtime.project_session_container(&waited, &tenant);
        assert_eq!(refused.unwrap_err().code, "forbidden");
        assert!(!known("over"));

        // The conversation is still open: a new call gets in, and the one
        // that is over stays out. From the moment that nothing holds a call
        // for its end any more, the Store says that it is over.
        let done = std::sync::atomic::AtomicBool::new(false);
        let (calls, seen) = (40, std::sync::atomic::AtomicUsize::new(0));
        let order = std::sync::atomic::Ordering::SeqCst;
        let watched = (runtime.clone(), service.store.clone());
        std::thread::scope(|threads| {
            threads.spawn(|| {
                let (runtime, store) = &watched;
                for n in 0..calls {
                    let call = format!("new-{n}");
                    let mut held = false;
                    while !store.session_is_open(&call).unwrap_or(false) {
                        if done.load(order) {
                            return;
                        }
                        std::thread::yield_now();
                    }
                    loop {
                        // An error refuses the command too.
                        let holds = runtime.session_fenced(&call).unwrap_or(true);
                        let open = store.session_is_open(&call).unwrap();
                        assert!(!held || holds || !open, "{call}: a gap");
                        held |= holds;
                        if !holds && !open {
                            break;
                        }
                    }
                    seen.fetch_add(usize::from(held), order);
                }
            });
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(async {
                    for n in 0..calls {
                        let call = format!("new-{n}");
                        let ring = command(&call, "invite", None, ring.clone());
                        service
                            .canonical_session_held(key.clone(), ring, None, None, None)
                            .await
                            .unwrap();
                        assert!(known(&call));
                        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                        let end = command(&call, "end", Some(0), over.clone());
                        service
                            .canonical_session_held(key.clone(), end, None, None, None)
                            .await
                            .unwrap();
                    }
                })
            });
            done.store(true, order);
        });
        assert!(seen.load(order) > 0, "no call was seen while it was held");
        let refused = runtime.project_session_container(&waited, &tenant);
        assert_eq!(refused.unwrap_err().code, "forbidden");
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
        let service = crate::session_runtime::durable_open::test_session_host(store.clone()).await;
        let connect_protocol::Outcome::Conversation(room) = service
            .execute(
                key.id.clone(),
                connect_protocol::Operation::Create {
                    request_id: "room".into(),
                    request: connect_protocol::conversations::CreateRequest::persistent(vec![
                        other.clone(),
                    ]),
                },
            )
            .await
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
        let (same, projection) = service
            .runtime_session_command(key.id.clone(), request, None, None, || true)
            .await
            .unwrap();
        assert_eq!(same, receipt);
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
        current: impl Fn() -> bool + Send + Sync + 'static,
        routed: bool,
    ) -> Result<(OperationRecord, connect_store::PeerSessionProjection)> {
        request.normalize()?;
        let runtime = self;
        runtime.activate_memberships().await?;
        let store = self.media.store.clone();
        let signed = authority.is_some();
        let checked = request.clone();
        let proof = tokio::task::spawn_blocking(move || {
            if routed {
                if signed {
                    return Err(Error::forbidden());
                }
                return store
                    .admit_routed_session(&credential, &checked)
                    .map(Arc::new);
            }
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
        self.run_admitted_member_command(proof, request, signed, pending, current, None)
            .await
    }

    pub(crate) fn run_admitted_member_command(
        self: &Arc<Self>,
        proof: Arc<connect_store::RuntimeSessionAdmission>,
        request: Request,
        signed: bool,
        pending: Option<PendingInvitation>,
        current: impl Fn() -> bool + Send + Sync + 'static,
        task: Option<Box<connect_store::RuntimeTaskSession>>,
    ) -> crate::back_reference::Work<
        '_,
        Result<(OperationRecord, connect_store::PeerSessionProjection)>,
    > {
        Box::pin(async move {
            let runtime = self;
            let writer = runtime.membership_writer()?;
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
            let mut original_request = (resolved != request).then_some(request);
            let mut request = resolved;
            // A repeat of a command that followed a switch names the revision
            // before that switch again. Compare it with what was recorded.
            if let Some(applied) = writer
                .views
                .followed(&proof.actor.identity_id, &request.operation_id)
                .filter(|_| request.expected_revision.is_some())
            {
                original_request.get_or_insert_with(|| request.clone());
                request.expected_revision = Some(applied);
            }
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
            // The provider of an open telephone call cannot follow a role.
            // Refuse it here, before anything is saved, and the call goes on.
            let role = match &request.action {
                Action::Role { participant_id, .. }
                    if writer
                        .views
                        .operation(&proof.actor.identity_id, &operation)
                        .is_none() =>
                {
                    self.media.store.change_provider_role(
                        &request.conversation_id,
                        &request.session_id,
                        participant_id,
                    )?
                }
                _ => None,
            };
            // Sound stops with the command, not with its record. Only a switch
            // that waits to be saved can hold that record back.
            // A server that shuts down proves its right by this same call.
            if task.is_none()
                && !proof.routed_shutdown()
                && writer
                    .views
                    .operation(&proof.actor.identity_id, &operation)
                    .is_none()
            {
                admission.silences = Silences::of(&request.action);
                writer
                    .silence_now(&mut admission, &request)
                    .map_err(host::refused)?;
            }
            let silences = admission.silences.clone();
            let check = proof.clone();
            let host = writer.host.clone();
            let stop = runtime.stop.clone();
            let policy = if matches!(request.action, Action::Renegotiate { .. })
                && writer
                    .views
                    .operation(&proof.actor.identity_id, &operation)
                    .is_none()
            {
                let scheduled = runtime.reserve_codec_jobs(
                    proof.clone(),
                    &request,
                    session_k,
                    admission.occurred_ms,
                )?;
                admission.codec = scheduled.as_ref().map(|work| work.plan.clone());
                scheduled.map(|work| (Arc::downgrade(runtime), work))
            } else {
                None
            };
            let ending = matches!(request.action, Action::End { .. });
            let session = request.session_id.clone();
            let current = Arc::new(current);
            let disclosure = ending.then(|| current.clone());
            let deadline = writer
                .clock
                .checked_add(std::time::Duration::from_millis(admission.deadline))
                .ok_or_else(Error::storage)?;
            let owned = runtime.clone();
            let apply = async move {
                let writer = owned.membership_writer()?;
                writer
                    .execute_with_task(
                        admission,
                        request,
                        task,
                        check.routed_shutdown(),
                        move || !stop.is_cancelled() && check.issue_current() && current(),
                        move |slot, decision, seq| {
                            // The Session shows the new role by now.
                            drop(role);
                            host.dispatch(slot, decision);
                            if let Some((runtime, scheduled)) = policy {
                                if let Some(runtime) = runtime.upgrade() {
                                    if let Err(error) = runtime.issue_codec_jobs(scheduled, seq) {
                                        tracing::error!(code=%error.code, "Codec aggregate publication failed");
                                        runtime.stop.cancel();
                                    }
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
                let silenced = silences.map(|sound| (runtime.clone(), session.clone(), sound));
                runtime.spawn_native_control(async move {
                    let ended = apply.await;
                    if let (Err(_), Some((runtime, session, _))) =
                        (&ended, silenced.filter(|(_, _, sound)| sound.stopped()))
                    {
                        // Its people were cut off already. A silent call that
                        // nobody ends would be worse than one without a record
                        // yet: hang up, and the empty Session ends by itself.
                        let sid = rvoip_core::ids::SessionId::from_string(session);
                        let _ = runtime
                            .core
                            .end_session(sid, rvoip_core::adapter::EndReason::Normal)
                            .await;
                    }
                    let _ = tx.send(ended);
                })?;
                tokio::time::timeout_at(deadline, rx)
                    .await
                    .map_err(|_| Error::new("unavailable", "Session shutdown is still pending"))?
                    .map_err(|_| Error::storage())??;
            } else {
                apply.await?;
            }
            // Publishing a receipt never extends the caller's right to see it.
            // Reuse only the original in-memory revocation and expiry pins.
            // Check them first: a withdrawn caller is refused as such, not as
            // a retryable read of its retired appearance.
            let disclose = || {
                if runtime.stop.is_cancelled()
                    || !proof.current()
                    || disclosure.as_ref().is_some_and(|valid| !valid())
                {
                    return Err(Error::forbidden());
                }
                Ok(())
            };
            disclose()?;
            let result = writer
                .views
                .result(&directory, session_k, &actor, &operation)
                .map_err(host::refused)?;
            disclose()?;
            Ok(result)
        })
    }
}
