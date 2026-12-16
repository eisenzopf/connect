//! Isolated Session command boundary. Exercise real admission and the Rust
//! membership decision. No Service dependency, network I/O or SQL Session rows.
use super::*;
use crate::{RuntimeInvitation, RuntimeRoster, RuntimeRosterMember};
use connect_protocol::transitions::{OperationRecord, OperationState};
use connect_session_runtime::{
    membership::{ConversationId, Grant, IdentityId, Original, Role, SessionMembership},
    OriginalId, ParticipantId, Session, SessionId,
};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicUsize, Ordering};

impl Mounted {
    pub fn host(&self) -> Arc<AtomicUsize> {
        let issued = Arc::new(AtomicUsize::new(0));
        let attempts = issued.clone();
        let weak = Arc::downgrade(&self.store);
        self.store
            .install_runtime_session_commands(move |credential, request, implicit| {
                attempts.fetch_add(1, Ordering::SeqCst);
                assert!(implicit.is_none());
                let store = weak.upgrade().ok_or_else(Error::storage)?;
                let proof = store.admit_runtime_session(&credential, &request, None)?;
                let session_control::Action::Invite {
                    participants,
                    medium,
                    intent,
                    capabilities,
                } = &request.action
                else {
                    return Err(Error::forbidden());
                };
                assert_eq!(participants.len(), 1);
                assert_eq!(intent, "incoming-call");
                let caller = proof.member.clone();
                let target = proof.resolve(&participants[0])?.member.clone();
                let conversation = ConversationId::new(&request.conversation_id).unwrap();
                let session = SessionId::new(&request.session_id).unwrap();
                let grant = |m: &MemberView| Grant {
                    conversation: conversation.clone(),
                    session: session.clone(),
                    participant: ParticipantId::new(&m.participant_id).unwrap(),
                    identity: IdentityId::new(&m.identity_id).unwrap(),
                    epoch: m.membership_epoch,
                    role: Role::new(&m.role).unwrap(),
                };
                let mut membership = SessionMembership::new(
                    conversation.clone(),
                    session.clone(),
                    Default::default(),
                );
                let original = Original {
                    id: OriginalId::new(&request.operation_id).unwrap(),
                    digest: hex::encode(Sha256::digest(serde_jcs::to_vec(&request).unwrap())),
                };
                let decision = membership
                    .open(
                        &mut Session::new(8),
                        &original,
                        grant(&caller),
                        vec![grant(&target)],
                    )
                    .map_err(|_| Error::forbidden())?;
                assert!(decision.decision().unwrap().intent.is_some());
                let record_id = format!("opr_{}", uuid::Uuid::new_v4().simple());
                let invitation = Arc::new(RuntimeInvitation {
                    request: request.clone(),
                    gateway_digest: proof.gateway_digest(),
                    issuer: caller.identity_id.clone(),
                    participant: caller.participant_id.clone(),
                    epoch: caller.membership_epoch,
                    record_id: record_id.clone(),
                    resources: vec![target.identity_id.clone(), caller.identity_id.clone()],
                    targets: vec![(target.participant_id.clone(), target.membership_epoch)],
                });
                let now = crate::now();
                let view = session_control::SessionView {
                    id: request.session_id.clone(),
                    conversation_id: request.conversation_id.clone(),
                    state: "invited".into(),
                    media: session_control::media(medium)?,
                    intent: Some(intent.clone()),
                    capabilities_offer: Some(capabilities.clone()),
                    codec_preferences: vec![],
                    is_main: true,
                    revision: membership.revision(),
                    topology_revision: membership.revision(),
                    created_at: now,
                    updated_at: now,
                    ended_reason: None,
                };
                if !proof.current() {
                    return Err(Error::forbidden());
                }
                store.publish_runtime_roster(RuntimeRoster {
                    closed: false,
                    codec_policy: None,
                    record_retention: None,
                    terminal_reason_code: None,
                    record_connections: vec![],
                    counterpart_identity: target.identity_id.clone(),
                    session: view.clone(),
                    reconnect_deadline: None,
                    initiator_identity: caller.identity_id.clone(),
                    conversation_k: proof.conversation_k,
                    conversation_revision: proof.revision,
                    tenant: proof.tenant.clone(),
                    members: vec![
                        RuntimeRosterMember {
                            invitation: None,
                            role: caller.role.clone(),
                            member: caller,
                            state: "present".into(),
                            accepted: Some(capabilities.clone()),
                        },
                        RuntimeRosterMember {
                            invitation: Some(invitation),
                            role: target.role.clone(),
                            member: target,
                            state: "invited".into(),
                            accepted: None,
                        },
                    ],
                })?;
                let outcome = Outcome::SessionControl(session_control::ControlOutcome {
                    action: request.action.name().into(),
                    operation_id: request.operation_id.clone(),
                    session: view.clone(),
                    codec_reconciliation: None,
                });
                Ok((
                    OperationRecord {
                        operation_id: request.operation_id.clone(),
                        record_id,
                        command_type: request.action.required_scope().into(),
                        conversation_id: Some(request.conversation_id.clone()),
                        session_id: Some(request.session_id.clone()),
                        connection_id: None,
                        expected_revision: request.expected_revision,
                        subscription_record_id: None,
                        state: OperationState::Completed,
                        revision: 0,
                        expires_at: None,
                        created_at: now,
                        updated_at: now,
                        cancel_requested: false,
                        result: Some(serde_json::to_value(outcome).unwrap()),
                        problem: None,
                        effects: vec![],
                        causal_event_ids: vec![],
                        events_omitted: 0,
                    },
                    view,
                ))
            })
            .unwrap();
        issued
    }
}
